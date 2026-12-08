//go:build integration

// Needs a running Kafka (`make up-streaming`) and KAFKA_TESTS=1 (`make test-kafka`).
package kafka_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"realtime-chat/backend/internal/platform/events"
	"realtime-chat/backend/internal/platform/kafka"
)

func brokers(t *testing.T) []string {
	t.Helper()
	if os.Getenv("KAFKA_TESTS") != "1" {
		t.Skip("set KAFKA_TESTS=1 and run `make up-streaming` (or use `make test-kafka`)")
	}
	b := os.Getenv("KAFKA_BROKERS")
	if b == "" {
		t.Fatal("KAFKA_BROKERS must be set")
	}
	return strings.Split(b, ",")
}

func uniqueTopic(t *testing.T, bs []string, suffix string) string {
	t.Helper()
	topic := fmt.Sprintf("it.%d.%s", time.Now().UnixNano(), suffix)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := kafka.EnsureTopics(ctx, bs, kafka.TopicSet{Topics: []string{topic, topic + ".dlq"}, Partitions: 3, ReplicationFactor: 1, RetentionMS: 3600000}); err != nil {
		t.Fatalf("create topics: %v", err)
	}
	return topic
}

func envelope(t *testing.T, id, typ, key string) []byte {
	t.Helper()
	b, err := events.Envelope{EventID: id, Type: typ, SchemaVersion: events.SchemaVersion, OccurredAt: time.Now().UTC(),
		Producer: "it", Key: key, Payload: json.RawMessage(`{"n":1}`)}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func eventID(i int) string { return fmt.Sprintf("0198a4c2-7d3e-7a10-8f21-3b9d1c2e%04d", i) }

func newProducer(t *testing.T, bs []string) *kafka.Producer {
	t.Helper()
	p, err := kafka.NewProducer(bs, "it-producer")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func newConsumer(t *testing.T, bs []string, group string, topics ...string) *kafka.Consumer {
	t.Helper()
	c, err := kafka.NewConsumer(bs, group, topics, "it-consumer")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

// drain polls until it has n records or the deadline passes.
func drain(t *testing.T, c *kafka.Consumer, n int, d time.Duration) []events.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var out []events.Record
	for len(out) < n {
		recs, err := c.Poll(ctx)
		if err != nil {
			break
		}
		out = append(out, recs...)
	}
	return out
}

func TestProduceConsumeAndCommitRoundTrip(t *testing.T) {
	bs := brokers(t)
	topic := uniqueTopic(t, bs, "roundtrip")
	group := fmt.Sprintf("it-group-%d", time.Now().UnixNano())
	p := newProducer(t, bs)

	var recs []events.Record
	for i := 0; i < 6; i++ {
		recs = append(recs, events.Record{Topic: topic, Key: fmt.Sprintf("conv-%d", i%2), Value: envelope(t, eventID(i), events.TypeMessageCreated, "k"),
			Headers: map[string]string{events.HeaderEventID: eventID(i)}})
	}
	for i, err := range p.Produce(context.Background(), recs) {
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}

	c1 := newConsumer(t, bs, group, topic)
	got := drain(t, c1, 6, 30*time.Second)
	if len(got) != 6 {
		t.Fatalf("received %d of 6 records", len(got))
	}
	perKey := map[string][]int64{}
	for _, r := range got {
		perKey[r.Key] = append(perKey[r.Key], r.Offset)
		if r.Headers[events.HeaderEventID] == "" {
			t.Error("headers must survive the round trip")
		}
	}
	for k, offs := range perKey {
		for i := 1; i < len(offs); i++ {
			if offs[i] <= offs[i-1] {
				t.Errorf("records with key %s must stay in order within their partition: %v", k, offs)
			}
		}
	}
	if err := c1.Commit(context.Background(), got...); err != nil {
		t.Fatalf("commit: %v", err)
	}
	c1.Close()

	// A new member of the same group resumes after the committed offsets: nothing is redelivered.
	c2 := newConsumer(t, bs, group, topic)
	if again := drain(t, c2, 1, 8*time.Second); len(again) != 0 {
		t.Fatalf("committed records were delivered again: %d", len(again))
	}
}

func TestOversizedRecordIsClassifiedPermanent(t *testing.T) {
	bs := brokers(t)
	topic := uniqueTopic(t, bs, "toolarge")
	p := newProducer(t, bs)
	errs := p.Produce(context.Background(), []events.Record{
		{Topic: topic, Key: "k", Value: []byte(strings.Repeat("x", 3<<20))}, // far above the default 1 MiB limit
		{Topic: topic, Key: "k", Value: envelope(t, eventID(1), events.TypeMessageCreated, "k")},
	})
	if errs[0] == nil || !events.IsPermanent(errs[0]) {
		t.Fatalf("a too-large record can never succeed and must be reported as permanent: %v", errs[0])
	}
	if errs[1] != nil {
		t.Fatalf("a good record in the same call must still be accepted: %v", errs[1])
	}
}

func TestDeadLetterKeepsTheOriginalRecordAndExplainsWhy(t *testing.T) {
	bs := brokers(t)
	topic := uniqueTopic(t, bs, "dlq")
	p := newProducer(t, bs)
	orig := events.Record{Topic: topic, Key: "conv-9", Value: []byte("not an envelope"), Partition: 2, Offset: 41,
		Headers: map[string]string{"keep": "me"}}
	if err := p.DeadLetter(context.Background(), topic+".dlq", orig, fmt.Errorf("%w: boom", events.ErrMalformed), 3); err != nil {
		t.Fatal(err)
	}
	c := newConsumer(t, bs, fmt.Sprintf("it-dlq-%d", time.Now().UnixNano()), topic+".dlq")
	got := drain(t, c, 1, 30*time.Second)
	if len(got) != 1 {
		t.Fatalf("dead letter not found: %d", len(got))
	}
	r := got[0]
	if string(r.Value) != "not an envelope" || r.Key != "conv-9" || r.Headers["keep"] != "me" {
		t.Errorf("the original record must be preserved: %+v", r)
	}
	if !strings.Contains(r.Headers["dlq_error"], "malformed") || r.Headers["dlq_attempts"] != "3" ||
		r.Headers["dlq_source_topic"] != topic || r.Headers["dlq_source_partition"] != "2" || r.Headers["dlq_source_offset"] != "41" ||
		r.Headers["dlq_failed_at"] == "" {
		t.Errorf("dead-letter headers: %+v", r.Headers)
	}
}

// memStore is an in-memory deduplicating store for exercising the runner against real Kafka.
type memStore struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (m *memStore) ProcessOnce(ctx context.Context, consumer, id string, fn func(context.Context, pgx.Tx) error) (bool, error) {
	m.mu.Lock()
	dup := m.seen[consumer+id]
	m.mu.Unlock()
	if dup {
		return false, nil
	}
	if err := fn(ctx, nil); err != nil {
		return false, err
	}
	m.mu.Lock()
	m.seen[consumer+id] = true
	m.mu.Unlock()
	return true, nil
}

func TestRunnerAgainstRealKafkaHandlesDuplicatesAndPoisonEvents(t *testing.T) {
	bs := brokers(t)
	topic := uniqueTopic(t, bs, "runner")
	group := fmt.Sprintf("it-runner-%d", time.Now().UnixNano())
	p := newProducer(t, bs)
	store := &memStore{seen: map[string]bool{}}

	var mu sync.Mutex
	handled := map[string]int{}
	runner := func(c *kafka.Consumer) *events.Runner {
		return &events.Runner{
			Name: group, Fetcher: c, Store: store, DLQ: p, MaxAttempts: 2,
			Log:     slog.New(slog.NewJSONHandler(io.Discard, nil)),
			Backoff: func(int) time.Duration { return 10 * time.Millisecond },
			Handlers: map[string]events.Handler{events.TypeMessageCreated: func(_ context.Context, _ pgx.Tx, ev events.Envelope) error {
				mu.Lock()
				handled[ev.EventID]++
				mu.Unlock()
				return nil
			}},
		}
	}

	produce := func(recs ...events.Record) {
		for i, err := range p.Produce(context.Background(), recs) {
			if err != nil {
				t.Fatalf("produce %d: %v", i, err)
			}
		}
	}
	mk := func(i int) events.Record {
		return events.Record{Topic: topic, Key: "conv-1", Value: envelope(t, eventID(i), events.TypeMessageCreated, "conv-1")}
	}
	produce(mk(1), mk(2), mk(3), mk(2), events.Record{Topic: topic, Key: "conv-1", Value: []byte("garbage")}) // a duplicate and a poison record

	ctx, cancel := context.WithCancel(context.Background())
	c := newConsumer(t, bs, group, topic)
	r := runner(c)
	done := make(chan struct{})
	go func() { _ = r.Run(ctx); close(done) }()

	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) && !(r.Processed.Load() == 3 && r.Duplicates.Load() == 1 && r.DeadLettered.Load() == 1) {
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-done
	c.Close()
	if r.Processed.Load() != 3 || r.Duplicates.Load() != 1 || r.DeadLettered.Load() != 1 {
		t.Fatalf("processed=%d duplicates=%d deadLettered=%d (want 3, 1, 1)", r.Processed.Load(), r.Duplicates.Load(), r.DeadLettered.Load())
	}
	mu.Lock()
	for id, n := range handled {
		if n != 1 {
			t.Errorf("event %s was handled %d times, want exactly once", id, n)
		}
	}
	mu.Unlock()

	// The poison record is on the dead-letter topic with an explanation.
	dlq := newConsumer(t, bs, group+"-dlq", topic+".dlq")
	got := drain(t, dlq, 1, 30*time.Second)
	if len(got) != 1 || string(got[0].Value) != "garbage" || !strings.Contains(got[0].Headers["dlq_error"], "malformed") {
		t.Fatalf("dead letters: %+v", got)
	}

	// A restarted consumer in the same group continues after the commit: nothing is reprocessed.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	c2 := newConsumer(t, bs, group, topic)
	r2 := runner(c2)
	go func() { _ = r2.Run(ctx2) }()
	time.Sleep(8 * time.Second)
	cancel2()
	if r2.Processed.Load() != 0 {
		t.Fatalf("a restarted consumer must resume after the committed offsets, but processed %d", r2.Processed.Load())
	}
}
