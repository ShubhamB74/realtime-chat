package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"realtime-chat/backend/internal/platform/events"
)

type fakeStore struct {
	mu        sync.Mutex
	rows      []events.OutboxRow
	published []string
	failed    map[string]string
	dead      map[string]bool
	markErr   error
	pruned    int
	stats     int
}

func (f *fakeStore) PendingOutbox(_ context.Context, limit int) ([]events.OutboxRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []events.OutboxRow
	for _, r := range f.rows {
		if f.isDone(r.ID) {
			continue
		}
		if len(out) == limit {
			break
		}
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeStore) isDone(id string) bool {
	for _, p := range f.published {
		if p == id {
			return true
		}
	}
	return f.dead[id]
}

func (f *fakeStore) MarkPublished(_ context.Context, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.markErr != nil {
		return f.markErr
	}
	f.published = append(f.published, ids...)
	return nil
}

func (f *fakeStore) MarkFailed(_ context.Context, id, errText string, dead bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failed == nil {
		f.failed, f.dead = map[string]string{}, map[string]bool{}
	}
	f.failed[id] = errText
	if dead {
		f.dead[id] = true
	}
	return nil
}

func (f *fakeStore) PruneOutbox(context.Context, time.Time, int) (int64, error) {
	f.mu.Lock()
	f.pruned++
	f.mu.Unlock()
	return 0, nil
}
func (f *fakeStore) OutboxStats(context.Context) (events.OutboxStats, error) {
	f.mu.Lock()
	f.stats++
	f.mu.Unlock()
	return events.OutboxStats{}, nil
}

type fakeProducer struct {
	mu   sync.Mutex
	sent []events.Record
	fail func(i int, r events.Record) error
}

func (p *fakeProducer) Produce(_ context.Context, recs []events.Record) []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	errs := make([]error, len(recs))
	for i, r := range recs {
		if p.fail != nil {
			if err := p.fail(i, r); err != nil {
				errs[i] = err
				continue
			}
		}
		p.sent = append(p.sent, r)
	}
	return errs
}

type fakeLeader struct {
	mu       sync.Mutex
	grant    bool
	alive    error
	acquires int
	released int
}

func (l *fakeLeader) TryAcquire(context.Context) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.acquires++
	return l.grant, nil
}
func (l *fakeLeader) Alive(context.Context) error { l.mu.Lock(); defer l.mu.Unlock(); return l.alive }
func (l *fakeLeader) Release()                    { l.mu.Lock(); l.released++; l.mu.Unlock() }

func row(id string) events.OutboxRow {
	return events.OutboxRow{ID: id, Topic: events.TopicMessageCreated, Key: "conv-1", Type: events.TypeMessageCreated,
		Payload: []byte(`{"message_id":"m"}`), CreatedAt: time.Now().UTC()}
}

const (
	id1 = "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f01"
	id2 = "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f02"
	id3 = "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f03"
)

func newPub(s *fakeStore, p *fakeProducer, l *fakeLeader) *Publisher {
	return &Publisher{
		Store: s, Producer: p, Leader: l, Name: "test-publisher", Poll: time.Millisecond, BatchSize: 10,
		Log: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}
}

func TestPublishOnceSendsEnvelopesInOrderAndMarksThemPublished(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1), row(id2), row(id3)}}
	p := &fakeProducer{}
	n, err := newPub(s, p, &fakeLeader{}).PublishOnce(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if len(s.published) != 3 || s.published[0] != id1 || s.published[2] != id3 {
		t.Fatalf("published = %v", s.published)
	}
	for i, rec := range p.sent {
		env, err := events.Decode(rec.Value)
		if err != nil {
			t.Fatalf("record %d is not a valid envelope: %v", i, err)
		}
		if env.EventID != s.published[i] || env.Producer != "test-publisher" || env.SchemaVersion != events.SchemaVersion || env.Key != "conv-1" {
			t.Errorf("envelope %d = %+v", i, env)
		}
		if rec.Topic != events.TopicMessageCreated || rec.Key != "conv-1" || rec.Headers[events.HeaderEventID] != env.EventID || rec.Headers[events.HeaderType] != events.TypeMessageCreated {
			t.Errorf("record %d metadata = %+v", i, rec)
		}
	}
}

func TestNothingIsMarkedPublishedBeforeKafkaAcknowledges(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1)}}
	p := &fakeProducer{fail: func(int, events.Record) error { return errors.New("broker unavailable") }}
	n, err := newPub(s, p, &fakeLeader{}).PublishOnce(context.Background())
	if err == nil || n != 0 {
		t.Fatalf("n=%d err=%v: an unacknowledged event must report failure", n, err)
	}
	if len(s.published) != 0 {
		t.Fatalf("an unacknowledged event must stay pending: %v", s.published)
	}
	if s.failed[id1] == "" || s.dead[id1] {
		t.Errorf("a broker outage is retryable, not fatal: failed=%v dead=%v", s.failed, s.dead)
	}
	// The broker comes back: the same row goes out.
	p.fail = nil
	if n, err := newPub(s, p, &fakeLeader{}).PublishOnce(context.Background()); err != nil || n != 1 || len(s.published) != 1 {
		t.Fatalf("after recovery: n=%d err=%v published=%v", n, err, s.published)
	}
}

func TestPartialFailureMarksOnlyTheAcknowledgedRows(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1), row(id2), row(id3)}}
	p := &fakeProducer{fail: func(i int, _ events.Record) error {
		if i == 1 {
			return errors.New("leader election in progress")
		}
		return nil
	}}
	n, err := newPub(s, p, &fakeLeader{}).PublishOnce(context.Background())
	if err == nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if len(s.published) != 2 || s.published[0] != id1 || s.published[1] != id3 {
		t.Fatalf("published = %v", s.published)
	}
	pending, _ := s.PendingOutbox(context.Background(), 10)
	if len(pending) != 1 || pending[0].ID != id2 {
		t.Fatalf("the failed row must remain pending: %+v", pending)
	}
}

func TestPermanentRejectionParksTheRowWithoutBlockingTheQueue(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1), row(id2)}}
	p := &fakeProducer{fail: func(i int, _ events.Record) error {
		if i == 0 {
			return events.Permanent(errors.New("message too large"))
		}
		return nil
	}}
	n, err := newPub(s, p, &fakeLeader{}).PublishOnce(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("a parked row is not a retryable failure: n=%d err=%v", n, err)
	}
	if !s.dead[id1] || len(s.published) != 1 || s.published[0] != id2 {
		t.Fatalf("dead=%v published=%v", s.dead, s.published)
	}
	if pending, _ := s.PendingOutbox(context.Background(), 10); len(pending) != 0 {
		t.Fatalf("the queue must be clear: %+v", pending)
	}
}

func TestMalformedRowsAreParkedNotRetriedForever(t *testing.T) {
	bad := row(id1)
	bad.Key = "" // fails envelope validation
	s := &fakeStore{rows: []events.OutboxRow{bad, row(id2)}}
	p := &fakeProducer{}
	n, err := newPub(s, p, &fakeLeader{}).PublishOnce(context.Background())
	if err != nil || n != 1 || !s.dead[id1] || len(p.sent) != 1 {
		t.Fatalf("n=%d err=%v dead=%v sent=%d", n, err, s.dead, len(p.sent))
	}
}

func TestFailureToMarkPublishedMeansRepublishNotLoss(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1)}, markErr: errors.New("database went away")}
	p := &fakeProducer{}
	pub := newPub(s, p, &fakeLeader{})
	if _, err := pub.PublishOnce(context.Background()); err == nil {
		t.Fatal("a failed mark must be reported")
	}
	s.markErr = nil
	if n, err := pub.PublishOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("retry: n=%d err=%v", n, err)
	}
	if len(p.sent) != 2 {
		t.Fatalf("the event was sent twice (at-least-once; consumers deduplicate): %d", len(p.sent))
	}
	if first, _ := events.Decode(p.sent[0].Value); first.EventID != id1 {
		t.Error("both copies must carry the same event id")
	}
}

func TestBatchSizeBoundsEachRound(t *testing.T) {
	s := &fakeStore{}
	for i := 0; i < 25; i++ {
		s.rows = append(s.rows, row("0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f"+string(rune('0'+i/10))+string(rune('0'+i%10))))
	}
	pub := newPub(s, &fakeProducer{}, &fakeLeader{})
	pub.BatchSize = 10
	for round, want := range []int{10, 10, 5, 0} {
		if n, err := pub.PublishOnce(context.Background()); err != nil || n != want {
			t.Fatalf("round %d: n=%d err=%v want %d", round, n, err, want)
		}
	}
}

func TestOnlyTheLeaderPublishes(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1)}}
	p := &fakeProducer{}
	standby := &fakeLeader{grant: false}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_ = newPub(s, p, standby).Run(ctx)
	if len(p.sent) != 0 || standby.acquires == 0 {
		t.Fatalf("a standby must keep trying but never publish: sent=%d acquires=%d", len(p.sent), standby.acquires)
	}

	leader := &fakeLeader{grant: true}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	pub := newPub(s, p, leader)
	done := make(chan struct{})
	go func() { _ = pub.Run(ctx2); close(done) }()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		n := len(s.published)
		s.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel2()
	<-done
	if len(s.published) != 1 || leader.released == 0 {
		t.Fatalf("leader must publish and release leadership on shutdown: published=%v released=%d", s.published, leader.released)
	}
}

func TestLosingLeadershipStopsPublishingAndReacquires(t *testing.T) {
	s := &fakeStore{rows: []events.OutboxRow{row(id1)}}
	p := &fakeProducer{}
	leader := &fakeLeader{grant: true, alive: errors.New("connection lost")}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = newPub(s, p, leader).Run(ctx)
	if len(p.sent) != 0 {
		t.Fatalf("a deposed leader must not publish: %d", len(p.sent))
	}
	if leader.released == 0 || leader.acquires < 2 {
		t.Fatalf("it must step down and try again: released=%d acquires=%d", leader.released, leader.acquires)
	}
}
