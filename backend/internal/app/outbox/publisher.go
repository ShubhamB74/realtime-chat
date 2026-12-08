// Package outbox copies committed outbox rows to Kafka (ADR-012).
//
// Delivery is at least once: a row is marked published only after the broker acknowledged it, so
// a crash between the acknowledgement and the mark publishes the row again. Consumers deduplicate
// on the event id (the row id). Exactly one publisher is active at a time (leader election) which
// keeps events in commit order; the others wait as standbys.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"time"

	"realtime-chat/backend/internal/platform/events"
	"realtime-chat/backend/internal/platform/retry"
)

// Store is the outbox persistence (implemented by postgres.Store).
type Store interface {
	PendingOutbox(ctx context.Context, limit int) ([]events.OutboxRow, error)
	MarkPublished(ctx context.Context, ids []string) error
	MarkFailed(ctx context.Context, id, errText string, dead bool) error
	PruneOutbox(ctx context.Context, before time.Time, limit int) (int64, error)
	OutboxStats(ctx context.Context) (events.OutboxStats, error)
}

// Leader elects the single active publisher (implemented by postgres.Leader).
type Leader interface {
	TryAcquire(ctx context.Context) (bool, error)
	Alive(ctx context.Context) error
	Release()
}

// Publisher is the outbox relay.
type Publisher struct {
	Store     Store
	Producer  events.Producer
	Leader    Leader
	Name      string // recorded as the envelope's "producer"
	Poll      time.Duration
	BatchSize int
	Retention time.Duration // published rows older than this are deleted
	Log       *slog.Logger

	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error
}

func (p *Publisher) defaults() {
	if p.Poll <= 0 {
		p.Poll = 200 * time.Millisecond
	}
	if p.BatchSize <= 0 {
		p.BatchSize = 100
	}
	if p.Retention <= 0 {
		p.Retention = 24 * time.Hour
	}
	if p.Name == "" {
		p.Name = "outbox"
	}
	if p.Log == nil {
		p.Log = slog.Default()
	}
	if p.now == nil {
		p.now = time.Now
	}
	if p.sleep == nil {
		p.sleep = func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		}
	}
}

func jitter(d time.Duration) time.Duration {
	return d + time.Duration(rand.Int64N(int64(d)/2+1)) //nolint:gosec // jitter only
}

// Run publishes until ctx is done. Standbys poll for leadership; the leader relays.
func (p *Publisher) Run(ctx context.Context) error {
	p.defaults()
	for ctx.Err() == nil {
		ok, err := p.Leader.TryAcquire(ctx)
		if err != nil && ctx.Err() == nil {
			p.Log.Warn("outbox leadership check failed", slog.String("error", err.Error()))
		}
		if err != nil || !ok {
			if serr := p.sleep(ctx, jitter(5*p.Poll)); serr != nil {
				break
			}
			continue
		}
		p.Log.Info("outbox publisher is now the leader", slog.String("publisher", p.Name))
		p.lead(ctx)
		p.Leader.Release()
		p.Log.Info("outbox publisher stepped down", slog.String("publisher", p.Name))
		// Do not spin if leadership keeps flapping.
		if serr := p.sleep(ctx, jitter(5*p.Poll)); serr != nil {
			break
		}
	}
	return nil
}

// lead relays until leadership is lost or ctx ends.
func (p *Publisher) lead(ctx context.Context) {
	lastPrune, lastStats := time.Time{}, time.Time{}
	failures := 0
	for ctx.Err() == nil {
		if err := p.Leader.Alive(ctx); err != nil {
			if ctx.Err() == nil {
				p.Log.Warn("outbox leadership lost", slog.String("error", err.Error()))
			}
			return
		}
		n, err := p.PublishOnce(ctx)
		switch {
		case err != nil && ctx.Err() == nil:
			failures++
			p.Log.Warn("outbox publish failed; retrying with backoff",
				slog.Int("consecutive_failures", failures), slog.String("error", err.Error()))
			if serr := p.sleep(ctx, retry.Backoff(min(failures, 6), p.Poll, 10*time.Second, rand.Float64)); serr != nil { //nolint:gosec // jitter
				return
			}
			continue
		case err != nil:
			return
		}
		failures = 0

		now := p.now()
		if now.Sub(lastPrune) > time.Minute {
			lastPrune = now
			if pruned, err := p.Store.PruneOutbox(ctx, now.Add(-p.Retention), 5000); err != nil {
				p.Log.Warn("outbox prune failed", slog.String("error", err.Error()))
			} else if pruned > 0 {
				p.Log.Info("outbox pruned", slog.Int64("rows", pruned))
			}
		}
		if now.Sub(lastStats) > 30*time.Second {
			lastStats = now
			if st, err := p.Store.OutboxStats(ctx); err == nil {
				p.Log.Info("outbox backlog", slog.Int64("pending", st.Pending),
					slog.Float64("oldest_age_seconds", st.OldestAgeSec), slog.Int64("dead", st.Dead))
			}
		}

		if n >= p.BatchSize {
			continue // more work is waiting
		}
		if serr := p.sleep(ctx, jitter(p.Poll)); serr != nil {
			return
		}
	}
}

// PublishOnce relays one batch and returns how many rows reached Kafka. It returns an error when
// at least one row failed with a retryable error (the caller backs off); rows that Kafka rejected
// permanently are parked and do not cause an error.
func (p *Publisher) PublishOnce(ctx context.Context) (int, error) {
	p.defaults()
	rows, err := p.Store.PendingOutbox(ctx, p.BatchSize)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}

	recs := make([]events.Record, 0, len(rows))
	sendable := make([]events.OutboxRow, 0, len(rows))
	for _, r := range rows {
		env := events.Envelope{
			EventID: r.ID, Type: r.Type, SchemaVersion: events.SchemaVersion, OccurredAt: r.CreatedAt.UTC(),
			Producer: p.Name, Key: r.Key, Payload: r.Payload,
		}
		value, err := env.Encode()
		if err != nil { // a row that cannot even be encoded will never succeed
			if merr := p.Store.MarkFailed(ctx, r.ID, err.Error(), true); merr != nil {
				return 0, merr
			}
			p.Log.Error("outbox row is malformed and was parked", slog.String("event_id", r.ID), slog.String("error", err.Error()))
			continue
		}
		recs = append(recs, events.Record{
			Topic: r.Topic, Key: r.Key, Value: value,
			Headers: map[string]string{
				events.HeaderEventID: r.ID, events.HeaderType: r.Type,
				events.HeaderSchemaVersion: strconv.Itoa(events.SchemaVersion),
			},
		})
		sendable = append(sendable, r)
	}
	if len(recs) == 0 {
		return 0, nil
	}

	results := p.Producer.Produce(ctx, recs)
	if len(results) != len(recs) {
		return 0, fmt.Errorf("producer returned %d results for %d records", len(results), len(recs))
	}
	var published []string
	var retryable error
	for i, res := range results {
		row := sendable[i]
		switch {
		case res == nil:
			published = append(published, row.ID)
		case events.IsPermanent(res):
			if merr := p.Store.MarkFailed(ctx, row.ID, res.Error(), true); merr != nil {
				return len(published), merr
			}
			p.Log.Error("outbox row rejected by Kafka and parked",
				slog.String("event_id", row.ID), slog.String("topic", row.Topic), slog.String("error", res.Error()))
		default:
			if merr := p.Store.MarkFailed(ctx, row.ID, res.Error(), false); merr != nil && !errors.Is(merr, context.Canceled) {
				p.Log.Warn("could not record a failed attempt", slog.String("error", merr.Error()))
			}
			retryable = res
		}
	}
	// Mark what Kafka acknowledged. If this write fails the rows are published again next time:
	// duplicates are expected and consumers deduplicate.
	if err := p.Store.MarkPublished(ctx, published); err != nil {
		return 0, fmt.Errorf("rows were published but could not be marked (they will be republished): %w", err)
	}
	if retryable != nil {
		return len(published), fmt.Errorf("some events were not acknowledged: %w", retryable)
	}
	return len(published), nil
}
