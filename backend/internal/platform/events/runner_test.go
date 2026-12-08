package events

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// ---- fakes -----------------------------------------------------------------------------------

type fakeStore struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (f *fakeStore) ProcessOnce(ctx context.Context, consumer, id string, fn func(context.Context, pgx.Tx) error) (bool, error) {
	f.mu.Lock()
	key := consumer + "/" + id
	if f.seen[key] {
		f.mu.Unlock()
		return false, nil
	}
	f.mu.Unlock()
	if err := fn(ctx, nil); err != nil { // like a rollback: the claim is not recorded
		return false, err
	}
	f.mu.Lock()
	f.seen[key] = true
	f.mu.Unlock()
	return true, nil
}

type fakeDLQ struct {
	mu      sync.Mutex
	got     []Record
	topics  []string
	causes  []error
	attempt []int
	failFor int // fail this many times before succeeding
}

func (d *fakeDLQ) DeadLetter(_ context.Context, topic string, rec Record, cause error, attempts int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failFor > 0 {
		d.failFor--
		return errors.New("dlq unavailable")
	}
	d.got, d.topics, d.causes, d.attempt = append(d.got, rec), append(d.topics, topic), append(d.causes, cause), append(d.attempt, attempts)
	return nil
}

type fakeFetcher struct {
	mu        sync.Mutex
	batches   [][]Record
	committed []Record
	commitErr error
	cancel    context.CancelFunc
}

func (f *fakeFetcher) Poll(ctx context.Context) ([]Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.batches) == 0 {
		if f.cancel != nil {
			f.cancel()
		}
		return nil, ctx.Err()
	}
	b := f.batches[0]
	f.batches = f.batches[1:]
	return b, nil
}

func (f *fakeFetcher) Commit(_ context.Context, recs ...Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = append(f.committed, recs...)
	return f.commitErr
}

func record(t *testing.T, id, typ string, partition int32, offset int64) Record {
	t.Helper()
	e := valid()
	e.EventID, e.Type = id, typ
	b, err := e.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return Record{Topic: "chat.message.created.v1", Key: "conv-1", Value: b, Partition: partition, Offset: offset}
}

func ids(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f" + string(rune('0'+i/10)) + string(rune('0'+i%10))
	}
	return out
}

func newRunner(f *fakeFetcher, s *fakeStore, d *fakeDLQ, h Handler) *Runner {
	return &Runner{
		Name: "test", Fetcher: f, Store: s, DLQ: d, Handlers: map[string]Handler{TypeMessageCreated: h},
		MaxAttempts: 3, Log: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Backoff: func(int) time.Duration { return 0 },
		Sleep:   func(context.Context, time.Duration) error { return nil },
	}
}

func run(t *testing.T, r *Runner, f *fakeFetcher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f.cancel = cancel
	if err := r.Run(ctx); err != nil {
		t.Fatal(err)
	}
}

// ---- tests -----------------------------------------------------------------------------------

func TestSuccessfulEventsAreHandledInOrderAndCommittedAfterwards(t *testing.T) {
	id := ids(3)
	f := &fakeFetcher{batches: [][]Record{{record(t, id[0], TypeMessageCreated, 0, 10), record(t, id[1], TypeMessageCreated, 0, 11), record(t, id[2], TypeMessageCreated, 1, 7)}}}
	var order []string
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, &fakeDLQ{}, func(_ context.Context, _ pgx.Tx, ev Envelope) error {
		order = append(order, ev.EventID)
		if len(f.committed) != 0 {
			t.Error("offsets must not be committed before the batch was processed")
		}
		return nil
	})
	run(t, r, f)

	if len(order) != 3 || order[0] != id[0] || order[1] != id[1] || order[2] != id[2] {
		t.Fatalf("order = %v", order)
	}
	// One commit per partition, at the last processed offset.
	got := map[int32]int64{}
	for _, c := range f.committed {
		got[c.Partition] = c.Offset
	}
	if len(f.committed) != 2 || got[0] != 11 || got[1] != 7 {
		t.Fatalf("committed = %+v", f.committed)
	}
	if r.Processed.Load() != 3 {
		t.Errorf("processed = %d", r.Processed.Load())
	}
}

func TestRedeliveredEventHasItsEffectsAppliedOnce(t *testing.T) {
	id := ids(1)[0]
	rec := record(t, id, TypeMessageCreated, 0, 1)
	f := &fakeFetcher{batches: [][]Record{{rec}, {rec}, {rec}}} // duplicate publish / redelivery after a crash
	effects := 0
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, &fakeDLQ{}, func(context.Context, pgx.Tx, Envelope) error { effects++; return nil })
	run(t, r, f)
	if effects != 1 {
		t.Fatalf("effects = %d, want exactly 1", effects)
	}
	if r.Processed.Load() != 1 || r.Duplicates.Load() != 2 {
		t.Errorf("processed=%d duplicates=%d", r.Processed.Load(), r.Duplicates.Load())
	}
	if len(f.committed) != 3 {
		t.Errorf("duplicates must still be committed (they are done): %d", len(f.committed))
	}
}

func TestTransientFailureIsRetriedThenSucceeds(t *testing.T) {
	id := ids(1)[0]
	f := &fakeFetcher{batches: [][]Record{{record(t, id, TypeMessageCreated, 0, 5)}}}
	calls := 0
	dlq := &fakeDLQ{}
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, dlq, func(context.Context, pgx.Tx, Envelope) error {
		calls++
		if calls < 3 {
			return errors.New("database blip")
		}
		return nil
	})
	run(t, r, f)
	if calls != 3 || len(dlq.got) != 0 || r.Retried.Load() != 2 || r.Processed.Load() != 1 {
		t.Fatalf("calls=%d dlq=%d retried=%d processed=%d", calls, len(dlq.got), r.Retried.Load(), r.Processed.Load())
	}
	if len(f.committed) != 1 {
		t.Errorf("committed = %d", len(f.committed))
	}
}

func TestExhaustedRetriesGoToTheDeadLetterTopicAndAreCommitted(t *testing.T) {
	id := ids(2)
	f := &fakeFetcher{batches: [][]Record{{record(t, id[0], TypeMessageCreated, 0, 5), record(t, id[1], TypeMessageCreated, 0, 6)}}}
	dlq := &fakeDLQ{}
	var handled []string
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, dlq, func(_ context.Context, _ pgx.Tx, ev Envelope) error {
		handled = append(handled, ev.EventID)
		if ev.EventID == id[0] {
			return errors.New("always failing")
		}
		return nil
	})
	run(t, r, f)

	if len(dlq.got) != 1 || dlq.topics[0] != "chat.message.created.v1.dlq" || dlq.attempt[0] != 3 || dlq.causes[0] == nil {
		t.Fatalf("dlq: %+v attempts=%v", dlq.got, dlq.attempt)
	}
	if len(handled) != 4 { // 3 attempts for the poison event, then the next event is processed
		t.Fatalf("handled = %v", handled)
	}
	if len(f.committed) != 1 || f.committed[0].Offset != 6 {
		t.Fatalf("the partition must move past the dead-lettered event: %+v", f.committed)
	}
	if r.DeadLettered.Load() != 1 || r.Processed.Load() != 1 {
		t.Errorf("deadLettered=%d processed=%d", r.DeadLettered.Load(), r.Processed.Load())
	}
}

func TestPermanentErrorsAreNotRetried(t *testing.T) {
	id := ids(1)[0]
	f := &fakeFetcher{batches: [][]Record{{record(t, id, TypeMessageCreated, 0, 1)}}}
	calls := 0
	dlq := &fakeDLQ{}
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, dlq, func(context.Context, pgx.Tx, Envelope) error {
		calls++
		return Permanent(errors.New("payload is nonsense"))
	})
	run(t, r, f)
	if calls != 1 || len(dlq.got) != 1 || dlq.attempt[0] != 1 {
		t.Fatalf("calls=%d dlq=%d attempts=%v", calls, len(dlq.got), dlq.attempt)
	}
}

func TestUndecodableAndFutureSchemaRecordsAreDeadLetteredWithoutCallingHandlers(t *testing.T) {
	future := valid()
	future.SchemaVersion = SchemaVersion + 5
	futureBytes, _ := json.Marshal(future)
	f := &fakeFetcher{batches: [][]Record{{
		{Topic: "chat.message.created.v1", Key: "k", Value: []byte("garbage"), Partition: 0, Offset: 1},
		{Topic: "chat.message.created.v1", Key: "k", Value: futureBytes, Partition: 0, Offset: 2},
	}}}
	dlq := &fakeDLQ{}
	called := false
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, dlq, func(context.Context, pgx.Tx, Envelope) error { called = true; return nil })
	run(t, r, f)
	if called || len(dlq.got) != 2 || len(f.committed) != 1 || f.committed[0].Offset != 2 {
		t.Fatalf("called=%v dlq=%d committed=%+v", called, len(dlq.got), f.committed)
	}
	if !errors.Is(dlq.causes[0], ErrMalformed) || !errors.Is(dlq.causes[1], ErrUnsupportedVersion) {
		t.Errorf("causes = %v / %v", dlq.causes[0], dlq.causes[1])
	}
}

func TestEventTypesWithoutAHandlerAreIgnoredAndCommitted(t *testing.T) {
	id := ids(1)[0]
	f := &fakeFetcher{batches: [][]Record{{record(t, id, "something.else", 0, 9)}}}
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, &fakeDLQ{}, func(context.Context, pgx.Tx, Envelope) error {
		t.Error("handler must not run for a different event type")
		return nil
	})
	run(t, r, f)
	if r.Ignored.Load() != 1 || len(f.committed) != 1 {
		t.Fatalf("ignored=%d committed=%d", r.Ignored.Load(), len(f.committed))
	}
}

func TestDeadLetterFailureBlocksCommitUntilItSucceeds(t *testing.T) {
	id := ids(1)[0]
	f := &fakeFetcher{batches: [][]Record{{record(t, id, TypeMessageCreated, 0, 3)}}}
	dlq := &fakeDLQ{failFor: 4}
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, dlq, func(context.Context, pgx.Tx, Envelope) error { return errors.New("boom") })
	run(t, r, f)
	if len(dlq.got) != 1 || len(f.committed) != 1 {
		t.Fatalf("the record must eventually be parked and then committed: dlq=%d committed=%d", len(dlq.got), len(f.committed))
	}
}

func TestDeadLetterThatNeverSucceedsNeverCommits(t *testing.T) {
	id := ids(1)[0]
	f := &fakeFetcher{batches: [][]Record{{record(t, id, TypeMessageCreated, 0, 3)}}}
	dlq := &fakeDLQ{failFor: 1 << 30}
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, dlq, func(context.Context, pgx.Tx, Envelope) error { return errors.New("boom") })
	attempts := 0
	ctx, cancel := context.WithCancel(context.Background())
	r.Sleep = func(context.Context, time.Duration) error {
		if attempts++; attempts > 5 {
			cancel() // the process is shut down while the dead-letter topic is unreachable
		}
		return nil
	}
	if err := r.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.committed) != 0 {
		t.Fatalf("an event that was neither processed nor parked must never be committed: %+v", f.committed)
	}
}

func TestCommitFailureDoesNotStopProcessing(t *testing.T) {
	id := ids(2)
	f := &fakeFetcher{batches: [][]Record{{record(t, id[0], TypeMessageCreated, 0, 1)}, {record(t, id[1], TypeMessageCreated, 0, 2)}}, commitErr: errors.New("rebalance in progress")}
	n := 0
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, &fakeDLQ{}, func(context.Context, pgx.Tx, Envelope) error { n++; return nil })
	run(t, r, f)
	if n != 2 {
		t.Fatalf("handled %d, want 2", n)
	}
}

func TestCancellationMidBatchCommitsOnlyWhatFinished(t *testing.T) {
	id := ids(3)
	f := &fakeFetcher{batches: [][]Record{{record(t, id[0], TypeMessageCreated, 0, 1), record(t, id[1], TypeMessageCreated, 0, 2), record(t, id[2], TypeMessageCreated, 0, 3)}}}
	ctx, cancel := context.WithCancel(context.Background())
	r := newRunner(f, &fakeStore{seen: map[string]bool{}}, &fakeDLQ{}, func(ctx context.Context, _ pgx.Tx, ev Envelope) error {
		if ev.EventID == id[1] {
			cancel() // shutdown arrives while the second event is being processed
			return ctx.Err()
		}
		return nil
	})
	if err := r.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.committed) != 1 || f.committed[0].Offset != 1 {
		t.Fatalf("only the first event was finished: %+v", f.committed)
	}
}
