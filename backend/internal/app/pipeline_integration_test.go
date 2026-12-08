//go:build integration

// End-to-end test of the Phase 4B pipeline against real PostgreSQL and Kafka:
//
//	SendMessage -> outbox row -> publisher -> Kafka -> planner consumer -> notification.requested
//	-> outbox -> publisher -> Kafka
//
// It also exercises the exit criteria: nothing is lost while the publisher is down, duplicates and
// redelivery after a "crash before commit" are harmless, and a poison record is dead-lettered.
//
// Needs `make up-streaming`, a migrated database and KAFKA_TESTS=1 (`make test-kafka`). Stop any
// running worker first: it would process the same topics.
package app_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"realtime-chat/backend/internal/app/outbox"
	"realtime-chat/backend/internal/app/planner"
	"realtime-chat/backend/internal/domain"
	"realtime-chat/backend/internal/platform/events"
	"realtime-chat/backend/internal/platform/gwbus"
	"realtime-chat/backend/internal/platform/kafka"
	"realtime-chat/backend/internal/store/postgres"
)

type alwaysLeader struct{}

func (alwaysLeader) TryAcquire(context.Context) (bool, error) { return true, nil }
func (alwaysLeader) Alive(context.Context) error              { return nil }
func (alwaysLeader) Release()                                 {}

// failCommit simulates a consumer that crashes after processing but before committing offsets.
type failCommit struct{ events.Fetcher }

func (failCommit) Commit(context.Context, ...events.Record) error {
	return errors.New("simulated crash before commit")
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", d, what)
}

func TestMessagesFlowThroughOutboxKafkaAndPlanner(t *testing.T) {
	if os.Getenv("KAFKA_TESTS") != "1" {
		t.Skip("set KAFKA_TESTS=1 and run `make up-streaming` (or use `make test-kafka`)")
	}
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	dbURL := os.Getenv("DATABASE_URL")
	if len(brokers) == 0 || brokers[0] == "" || dbURL == "" {
		t.Fatal("KAFKA_BROKERS and DATABASE_URL must be set")
	}
	ctx := context.Background()
	quiet := slog.New(slog.NewJSONHandler(io.Discard, nil))

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := postgres.NewStore(pool)

	mainTopics, dlqTopics := kafka.Topics()
	if err := kafka.EnsureTopics(ctx, brokers,
		kafka.TopicSet{Topics: mainTopics, Partitions: 3, ReplicationFactor: 1, RetentionMS: 3600000 * 24},
		kafka.TopicSet{Topics: dlqTopics, Partitions: 3, ReplicationFactor: 1, RetentionMS: 3600000 * 24}); err != nil {
		t.Fatalf("topics: %v", err)
	}

	// ---- data: a sender and an offline recipient in a group ---------------------------------------
	mkUser := func(tag string) (domain.User, domain.Device) {
		u, err := st.CreateUser(ctx, fmt.Sprintf("pipe-%s-%d@example.test", tag, time.Now().UnixNano()), tag, "x")
		if err != nil {
			t.Fatal(err)
		}
		hash := make([]byte, 32)
		_, _ = rand.Read(hash)
		d, _, err := st.CreateLoginSession(ctx, domain.CreateLoginParams{UserID: u.ID, DeviceName: tag, Platform: "web", TokenHash: hash, TTL: time.Hour, MaxDevices: 10})
		if err != nil {
			t.Fatal(err)
		}
		return u, d
	}
	sender, senderDev := mkUser("sender")
	recipient, _ := mkUser("recipient")
	conv, err := st.CreateGroup(ctx, sender.ID, "Pipeline", []string{recipient.ID})
	if err != nil {
		t.Fatal(err)
	}
	group := fmt.Sprintf("it-pipeline-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM outbox_events WHERE key = ANY($1::text[])`, []string{conv.ID, recipient.ID})
		_, _ = pool.Exec(c, `DELETE FROM consumed_events WHERE consumer = $1`, group)
		_, _ = pool.Exec(c, `DELETE FROM conversations WHERE id = $1::uuid`, conv.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = ANY($1::text[]::uuid[])`, []string{sender.ID, recipient.ID})
	})

	count := func(q string, args ...any) int {
		var n int
		if err := pool.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}

	// ---- 1. messages are accepted while no publisher and no worker is running ----------------------
	const total = 5
	for i := 0; i < total; i++ {
		if _, err := st.SendMessage(ctx, domain.SendParams{ConversationID: conv.ID, UserID: sender.ID, DeviceID: senderDev.ID,
			IdempotencyKey: fmt.Sprintf("pipe-key-%04d", i), Body: fmt.Sprintf("message %d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	pending := count(`SELECT count(*) FROM outbox_events WHERE key = $1 AND topic = $2 AND published_at IS NULL`, conv.ID, events.TopicMessageCreated)
	if pending != total {
		t.Fatalf("every accepted message must have an unpublished event waiting (downtime loses nothing): %d of %d", pending, total)
	}

	// ---- 2. the publisher comes up and drains the backlog; the planner consumes ---------------------
	prod, err := kafka.NewProducer(brokers, "it-pipeline")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	pubCtx, stopPub := context.WithCancel(ctx)
	t.Cleanup(stopPub)
	pub := &outbox.Publisher{Store: st, Producer: prod, Leader: alwaysLeader{}, Name: "it-pipeline", Poll: 50 * time.Millisecond, BatchSize: 50, Log: quiet}
	go func() { _ = pub.Run(pubCtx) }()

	pl := &planner.Planner{Store: st, Presence: gwbus.NewMem(), Log: quiet} // nobody is online
	handler := func(ctx context.Context, tx pgx.Tx, env events.Envelope) error {
		var m events.MessageCreated
		if json.Unmarshal(env.Payload, &m) != nil || m.ConversationID != conv.ID {
			return nil // another test's or the dev environment's event: not ours to process
		}
		return pl.Handle(ctx, tx, env)
	}
	newRunner := func(crashBeforeCommit bool) (*events.Runner, func()) {
		c, err := kafka.NewConsumer(brokers, group, []string{events.TopicMessageCreated}, "it-pipeline")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		var f events.Fetcher = c
		if crashBeforeCommit {
			f = failCommit{c}
		}
		r := &events.Runner{Name: group, Fetcher: f, Store: st, DLQ: prod, MaxAttempts: 3, Log: quiet,
			Backoff:  func(int) time.Duration { return 50 * time.Millisecond },
			Handlers: map[string]events.Handler{events.TypeMessageCreated: handler}}
		rctx, cancel := context.WithCancel(ctx)
		go func() { _ = r.Run(rctx) }()
		// Stopping must also leave the consumer group; a member that merely stops polling would
		// keep its partitions and starve its replacement until the session times out.
		return r, func() { cancel(); c.Close() }
	}
	runner1, stop1 := newRunner(true)
	t.Cleanup(stop1)

	eventually(t, 60*time.Second, "all message.created events to be published", func() bool {
		return count(`SELECT count(*) FROM outbox_events WHERE key = $1 AND topic = $2 AND published_at IS NOT NULL`, conv.ID, events.TopicMessageCreated) == total
	})
	claimed := func() int {
		return count(`SELECT count(*) FROM consumed_events c WHERE c.consumer = $1 AND c.event_id IN (
		                SELECT id FROM outbox_events WHERE key = $2 AND topic = $3)`, group, conv.ID, events.TopicMessageCreated)
	}
	distinctNotified := func() int {
		return count(`SELECT count(DISTINCT payload->>'message_id') FROM outbox_events
		              WHERE topic = $1 AND key = $2 AND payload->>'conversation_id' = $3`, events.TopicNotificationRequested, recipient.ID, conv.ID)
	}
	eventually(t, 60*time.Second, "the planner to process every event", func() bool { return claimed() == total && distinctNotified() == total })

	// ---- 3. the follow-up events travel through the outbox to Kafka too -----------------------------
	eventually(t, 60*time.Second, "notification.requested events to be published", func() bool {
		return count(`SELECT count(*) FROM outbox_events WHERE topic = $1 AND key = $2 AND payload->>'conversation_id' = $3 AND published_at IS NULL`,
			events.TopicNotificationRequested, recipient.ID, conv.ID) == 0
	})
	reader, err := kafka.NewConsumer(brokers, group+"-reader", []string{events.TopicNotificationRequested}, "it-reader")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reader.Close)
	seen := map[string]bool{}
	readCtx, cancelRead := context.WithTimeout(ctx, 60*time.Second)
	defer cancelRead()
	for len(seen) < total && readCtx.Err() == nil {
		recs, err := reader.Poll(readCtx)
		if err != nil {
			break
		}
		for _, r := range recs {
			env, err := events.Decode(r.Value)
			if err != nil || r.Key != recipient.ID {
				continue
			}
			var n events.NotificationRequested
			if json.Unmarshal(env.Payload, &n) == nil && n.ConversationID == conv.ID {
				if n.UserID != recipient.ID || n.Reason != planner.ReasonOfflineMessage || strings.Contains(string(env.Payload), "message ") {
					t.Fatalf("unexpected notification payload (it must carry no content): %s", env.Payload)
				}
				seen[n.MessageID] = true
			}
		}
	}
	if len(seen) != total {
		t.Fatalf("read %d of %d notification requests back from Kafka", len(seen), total)
	}

	// ---- 4. a duplicate publish is harmless ----------------------------------------------------------
	var dupID string
	var dupPayload string
	var dupAt time.Time
	if err := pool.QueryRow(ctx, `SELECT id::text, payload::text, created_at FROM outbox_events WHERE key = $1 AND topic = $2 ORDER BY id LIMIT 1`,
		conv.ID, events.TopicMessageCreated).Scan(&dupID, &dupPayload, &dupAt); err != nil {
		t.Fatal(err)
	}
	dupBytes, err := events.Envelope{EventID: dupID, Type: events.TypeMessageCreated, SchemaVersion: events.SchemaVersion, OccurredAt: dupAt.UTC(),
		Producer: "it-duplicate", Key: conv.ID, Payload: json.RawMessage(dupPayload)}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	before := runner1.Duplicates.Load()
	if errs := prod.Produce(ctx, []events.Record{{Topic: events.TopicMessageCreated, Key: conv.ID, Value: dupBytes}}); errs[0] != nil {
		t.Fatal(errs[0])
	}
	eventually(t, 30*time.Second, "the duplicate to be recognized", func() bool { return runner1.Duplicates.Load() > before })
	if claimed() != total || distinctNotified() != total {
		t.Fatalf("a duplicate event must change nothing: claimed=%d notified=%d", claimed(), distinctNotified())
	}

	// ---- 5. the consumer "crashes" before committing; its replacement re-reads everything ---------
	stop1() // runner1 never managed to commit an offset
	runner2, stop2 := newRunner(false)
	t.Cleanup(stop2)
	eventually(t, 60*time.Second, "the replacement consumer to see the redelivered events as duplicates",
		func() bool { return runner2.Duplicates.Load() >= int64(total) })
	if claimed() != total || distinctNotified() != total {
		t.Fatalf("redelivery after a crash must not repeat effects: claimed=%d notified=%d", claimed(), distinctNotified())
	}

	// ---- 6. a poison record is parked on the dead-letter topic -------------------------------------
	marker := fmt.Sprintf("garbage-%d", time.Now().UnixNano())
	if errs := prod.Produce(ctx, []events.Record{{Topic: events.TopicMessageCreated, Key: conv.ID, Value: []byte(marker)}}); errs[0] != nil {
		t.Fatal(errs[0])
	}
	dlq, err := kafka.NewConsumer(brokers, group+"-dlq", []string{events.TopicMessageCreated + ".dlq"}, "it-dlq")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dlq.Close)
	dlqCtx, cancelDLQ := context.WithTimeout(ctx, 60*time.Second)
	defer cancelDLQ()
	found := false
	for !found && dlqCtx.Err() == nil {
		recs, err := dlq.Poll(dlqCtx)
		if err != nil {
			break
		}
		for _, r := range recs {
			if string(r.Value) == marker {
				found = true
				if !strings.Contains(r.Headers["dlq_error"], "malformed") {
					t.Errorf("dead letter must explain itself: %v", r.Headers)
				}
			}
		}
	}
	if !found {
		t.Fatal("the poison record never reached the dead-letter topic")
	}
}
