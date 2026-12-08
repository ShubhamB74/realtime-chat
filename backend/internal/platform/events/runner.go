package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"realtime-chat/backend/internal/platform/retry"
)

// Record is one Kafka record, independent of the client library.
type Record struct {
	Topic     string
	Key       string
	Value     []byte
	Headers   map[string]string
	Partition int32
	Offset    int64
	// Raw is an opaque handle the transport adapter needs to commit the record.
	Raw any
}

// Producer writes records and reports a result per record, in input order. An error wrapped
// with Permanent will never succeed; any other error is worth retrying.
type Producer interface {
	Produce(ctx context.Context, recs []Record) []error
}

// Fetcher reads records for a consumer group and commits progress.
type Fetcher interface {
	Poll(ctx context.Context) ([]Record, error)
	// Commit records that everything up to and including each given record was processed.
	Commit(ctx context.Context, recs ...Record) error
}

// DeadLetterer parks a record that could not be processed.
type DeadLetterer interface {
	DeadLetter(ctx context.Context, dlqTopic string, rec Record, cause error, attempts int) error
}

// Store provides idempotent, transactional processing (implemented by postgres.Store).
type Store interface {
	// ProcessOnce claims (consumer, eventID) and runs fn in the same transaction. If the event
	// was already processed it returns ran=false without calling fn. If fn fails, nothing
	// (including the claim) is committed.
	ProcessOnce(ctx context.Context, consumer, eventID string, fn func(ctx context.Context, tx pgx.Tx) error) (ran bool, err error)
}

// Handler processes one event inside the transaction opened by ProcessOnce. Effects written to
// the database through tx commit atomically with the deduplication claim; effects outside the
// database must be idempotent themselves.
type Handler func(ctx context.Context, tx pgx.Tx, ev Envelope) error

// Runner consumes records and processes them with at-least-once delivery and effectively-once
// effects:
//
//   - the offset is committed only after the event was processed (or dead-lettered);
//   - a failing handler is retried with exponential backoff and jitter, up to MaxAttempts;
//   - an event that still fails, is malformed, or has an unsupported schema version is written to
//     the dead-letter topic "<topic>.dlq" and then skipped, so one bad event cannot block a
//     partition forever;
//   - if even the dead-letter write fails, the runner keeps retrying and does NOT commit, so
//     nothing is ever dropped silently;
//   - redelivery (rebalance, crash before commit, duplicate publish) is harmless because
//     processing is deduplicated on the event id.
//
// Processing is sequential per Runner. A retrying event delays the records behind it on its
// partition for the duration of the retries (head-of-line blocking, bounded by MaxAttempts).
type Runner struct {
	Name        string // consumer name used for deduplication; keep it stable across deployments
	Fetcher     Fetcher
	Store       Store
	DLQ         DeadLetterer
	Handlers    map[string]Handler // by event type; unknown types are skipped
	MaxAttempts int
	Log         *slog.Logger
	Backoff     func(attempt int) time.Duration
	Sleep       func(ctx context.Context, d time.Duration) error

	Processed    atomic.Int64 // events whose handler ran
	Duplicates   atomic.Int64 // events skipped because they were already processed
	Retried      atomic.Int64
	DeadLettered atomic.Int64
	Ignored      atomic.Int64 // events of a type this consumer does not handle
}

func (r *Runner) defaults() {
	if r.MaxAttempts < 1 {
		r.MaxAttempts = 5
	}
	if r.Backoff == nil {
		r.Backoff = func(attempt int) time.Duration {
			return retry.Backoff(attempt-1, 200*time.Millisecond, 5*time.Second, rand.Float64) //nolint:gosec // jitter
		}
	}
	if r.Sleep == nil {
		r.Sleep = func(ctx context.Context, d time.Duration) error {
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
	if r.Log == nil {
		r.Log = slog.Default()
	}
}

// Run consumes until ctx is done. It returns nil on a clean stop.
func (r *Runner) Run(ctx context.Context) error {
	r.defaults()
	pollFailures := 0
	for ctx.Err() == nil {
		recs, err := r.Fetcher.Poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			pollFailures++
			r.Log.Warn("poll failed; retrying", slog.String("consumer", r.Name), slog.String("error", err.Error()))
			if serr := r.Sleep(ctx, r.Backoff(min(pollFailures, 6))); serr != nil {
				break
			}
			continue
		}
		pollFailures = 0

		done := make([]Record, 0, len(recs))
		for _, rec := range recs {
			if err := r.process(ctx, rec); err != nil {
				break // only context cancellation; commit what finished
			}
			done = append(done, rec)
		}
		r.commit(done)
	}
	return nil
}

// commit acknowledges the last processed record of every partition. A failure is only logged:
// offsets are cumulative, so a later commit covers it, and redelivery is deduplicated anyway.
func (r *Runner) commit(done []Record) {
	if len(done) == 0 {
		return
	}
	type tp struct {
		topic string
		part  int32
	}
	last := map[tp]Record{}
	for _, rec := range done {
		k := tp{rec.Topic, rec.Partition}
		if cur, ok := last[k]; !ok || rec.Offset > cur.Offset {
			last[k] = rec
		}
	}
	recs := make([]Record, 0, len(last))
	for _, rec := range last {
		recs = append(recs, rec)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second) // also works while shutting down
	defer cancel()
	if err := r.Fetcher.Commit(ctx, recs...); err != nil {
		r.Log.Warn("offset commit failed; records may be redelivered and will be deduplicated",
			slog.String("consumer", r.Name), slog.String("error", err.Error()))
	}
}

// process handles one record. It returns an error only if ctx was cancelled mid-way (the record
// must then not be committed); every other outcome ends with the record processed, skipped as a
// duplicate or an unhandled type, or dead-lettered.
func (r *Runner) process(ctx context.Context, rec Record) error {
	env, err := Decode(rec.Value)
	if err != nil {
		return r.deadLetter(ctx, rec, err, 0)
	}
	h, ok := r.Handlers[env.Type]
	if !ok {
		r.Ignored.Add(1)
		return nil
	}

	var cause error
	attempts := 0
	for attempt := 1; attempt <= r.MaxAttempts; attempt++ {
		attempts = attempt
		ran, err := r.Store.ProcessOnce(ctx, r.Name, env.EventID, func(ctx context.Context, tx pgx.Tx) error {
			return h(ctx, tx, env)
		})
		if err == nil {
			if ran {
				r.Processed.Add(1)
			} else {
				r.Duplicates.Add(1)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		cause = err
		if IsPermanent(err) {
			break
		}
		if attempt < r.MaxAttempts {
			r.Retried.Add(1)
			r.Log.Warn("event handler failed; retrying",
				slog.String("consumer", r.Name), slog.String("event_id", env.EventID), slog.String("type", env.Type),
				slog.Int("attempt", attempt), slog.String("error", err.Error()))
			if serr := r.Sleep(ctx, r.Backoff(attempt)); serr != nil {
				return serr
			}
		}
	}
	return r.deadLetter(ctx, rec, cause, attempts)
}

// deadLetter writes the record to "<topic>.dlq". It retries until that succeeds (or ctx ends),
// because committing past an event that was neither processed nor parked would lose it.
func (r *Runner) deadLetter(ctx context.Context, rec Record, cause error, attempts int) error {
	if cause == nil {
		cause = errors.New("unknown error")
	}
	for n := 1; ; n++ {
		err := r.DLQ.DeadLetter(ctx, rec.Topic+".dlq", rec, cause, attempts)
		if err == nil {
			r.DeadLettered.Add(1)
			r.Log.Error("event dead-lettered",
				slog.String("consumer", r.Name), slog.String("topic", rec.Topic),
				slog.Int("partition", int(rec.Partition)), slog.Int64("offset", rec.Offset),
				slog.Int("attempts", attempts), slog.String("cause", cause.Error()))
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.Log.Error("dead-letter write failed; retrying (the record is not committed)",
			slog.String("consumer", r.Name), slog.String("error", err.Error()))
		if serr := r.Sleep(ctx, r.Backoff(min(n, 6))); serr != nil {
			return fmt.Errorf("stopped while dead-lettering: %w", serr)
		}
	}
}
