//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"realtime-chat/backend/internal/domain"
	"realtime-chat/backend/internal/platform/events"
	"realtime-chat/backend/internal/store/postgres"

	"github.com/jackc/pgx/v5"
)

type outboxRow struct {
	Type, Topic, Key string
	Payload          string
	PublishedAt      *time.Time
}

func outboxFor(t *testing.T, key string) []outboxRow {
	t.Helper()
	rows, err := pool(t).Query(context.Background(),
		`SELECT event_type, topic, key, payload::text, published_at FROM outbox_events WHERE key = $1 ORDER BY id`, key)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.Type, &r.Topic, &r.Key, &r.Payload, &r.PublishedAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func cleanOutbox(t *testing.T, keys ...string) {
	t.Helper()
	t.Cleanup(func() {
		for _, k := range keys {
			_, _ = pool(t).Exec(context.Background(), `DELETE FROM outbox_events WHERE key = $1`, k)
		}
	})
}

func TestSendWritesAMessageCreatedEventInTheSameTransaction(t *testing.T) {
	s := store(t)
	a, b := mkActor(t, s), mkActor(t, s)
	conv := mkGroupOf(t, s, a, b)
	cleanOutbox(t, conv)

	secret := "the body must never appear in an event"
	m := send(t, s, conv, a, "outbox-key-0001", secret).Message

	rows := outboxFor(t, conv)
	if len(rows) != 1 || rows[0].Type != events.TypeMessageCreated || rows[0].Topic != events.TopicMessageCreated {
		t.Fatalf("want exactly one message.created event, got %+v", rows)
	}
	if strings.Contains(rows[0].Payload, secret) || strings.Contains(rows[0].Payload, "body") {
		t.Fatalf("events must carry identifiers only, never content: %s", rows[0].Payload)
	}
	var p events.MessageCreated
	if err := json.Unmarshal([]byte(rows[0].Payload), &p); err != nil {
		t.Fatal(err)
	}
	if p.MessageID != m.ID || p.ConversationID != conv || p.Seq != 1 || p.ModSeq != 1 || p.SenderID == nil || *p.SenderID != a.user.ID {
		t.Fatalf("payload = %+v", p)
	}
	if rows[0].PublishedAt != nil {
		t.Error("a new event must start unpublished")
	}
}

func TestRetriesAndFailedWritesEmitNoEvents(t *testing.T) {
	s := store(t)
	a, b, stranger := mkActor(t, s), mkActor(t, s), mkActor(t, s)
	conv, other := mkGroupOf(t, s, a, b), mkGroupOf(t, s, a, b)
	cleanOutbox(t, conv, other)
	ctx := context.Background()

	send(t, s, conv, a, "outbox-key-0002", "once")
	send(t, s, conv, a, "outbox-key-0002", "once") // idempotent retry
	if _, err := s.SendMessage(ctx, domain.SendParams{ConversationID: conv, UserID: stranger.user.ID, DeviceID: stranger.dev.ID, IdempotencyKey: "outbox-key-0003", Body: "x"}); err == nil {
		t.Fatal("a stranger must not be able to send")
	}
	if _, err := s.SendMessage(ctx, domain.SendParams{ConversationID: other, UserID: a.user.ID, DeviceID: a.dev.ID, IdempotencyKey: "outbox-key-0002", Body: "x"}); err == nil {
		t.Fatal("key reuse across conversations must be refused")
	}
	if n := len(outboxFor(t, conv)); n != 1 {
		t.Errorf("conv has %d events, want exactly 1", n)
	}
	if n := len(outboxFor(t, other)); n != 0 {
		t.Errorf("a refused write must not leave an event behind, got %d", n)
	}
}

func TestEditAndDeleteEmitMessageUpdated(t *testing.T) {
	s := store(t)
	a, b := mkActor(t, s), mkActor(t, s)
	conv := mkGroupOf(t, s, a, b)
	cleanOutbox(t, conv)
	ctx := context.Background()

	m := send(t, s, conv, a, "outbox-key-0004", "first").Message
	if _, err := s.EditMessage(ctx, conv, m.ID, a.user.ID, "second"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteMessage(ctx, conv, m.ID, a.user.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteMessage(ctx, conv, m.ID, a.user.ID); err != nil { // no-op
		t.Fatal(err)
	}
	rows := outboxFor(t, conv)
	if len(rows) != 3 || rows[0].Type != events.TypeMessageCreated || rows[1].Type != events.TypeMessageUpdated || rows[2].Type != events.TypeMessageUpdated {
		t.Fatalf("want created, updated(edit), updated(delete) and nothing for the no-op delete: %+v", rows)
	}
	var edit, del events.MessageUpdated
	_ = json.Unmarshal([]byte(rows[1].Payload), &edit)
	_ = json.Unmarshal([]byte(rows[2].Payload), &del)
	if edit.Deleted || edit.EditedAt == nil || edit.ModSeq != 2 {
		t.Errorf("edit event: %+v", edit)
	}
	if !del.Deleted || del.DeletedAt == nil || del.ModSeq != 3 {
		t.Errorf("delete event: %+v", del)
	}
	for _, r := range rows[1:] {
		if r.Topic != events.TopicMessageUpdated || strings.Contains(r.Payload, "second") {
			t.Errorf("update events use their own topic and carry no content: %+v", r)
		}
	}
}

func TestOutboxInsertIsAtomicWithTheCallersTransaction(t *testing.T) {
	s := store(t)
	ctx := context.Background()
	key := fmt.Sprintf("atomic-%d", time.Now().UnixNano())
	cleanOutbox(t, key)
	ev := events.Outbound{Topic: "test.atomic", Key: key, Type: "test", Payload: map[string]string{"k": "v"}}

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.InsertOutbox(ctx, tx, ev); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(outboxFor(t, key)); n != 0 {
		t.Fatalf("a rolled-back transaction must leave no event, got %d", n)
	}

	tx, _ = pool(t).Begin(ctx)
	if err := s.InsertOutbox(ctx, tx, ev); err != nil {
		t.Fatal(err)
	}
	if n := len(outboxFor(t, key)); n != 0 {
		t.Fatal("an uncommitted event must be invisible to the publisher")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(outboxFor(t, key)); n != 1 {
		t.Fatalf("a committed transaction leaves its event, got %d", n)
	}
}

func TestPublisherQueueOrderingMarkingAndPruning(t *testing.T) {
	s := store(t)
	ctx := context.Background()
	topic := fmt.Sprintf("test.queue.%d", time.Now().UnixNano())
	key := topic
	cleanOutbox(t, key)
	for i := 0; i < 4; i++ {
		tx, _ := pool(t).Begin(ctx)
		if err := s.InsertOutbox(ctx, tx, events.Outbound{Topic: topic, Key: key, Type: "test", Payload: map[string]int{"n": i}}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mine := func() []events.OutboxRow {
		all, err := s.PendingOutbox(ctx, 5000)
		if err != nil {
			t.Fatal(err)
		}
		var out []events.OutboxRow
		for _, r := range all {
			if r.Topic == topic {
				out = append(out, r)
			}
		}
		return out
	}

	pending := mine()
	if len(pending) != 4 {
		t.Fatalf("pending = %d", len(pending))
	}
	for i := 1; i < len(pending); i++ {
		if pending[i-1].ID >= pending[i].ID {
			t.Fatal("rows must come back oldest first (by id)")
		}
	}
	var first struct{ N int }
	_ = json.Unmarshal(pending[0].Payload, &first)
	if first.N != 0 {
		t.Errorf("first row payload = %s", pending[0].Payload)
	}

	if err := s.MarkPublished(ctx, []string{pending[0].ID, pending[1].ID}); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkFailed(ctx, pending[2].ID, "broker unavailable", false); err != nil { // stays pending
		t.Fatal(err)
	}
	if err := s.MarkFailed(ctx, pending[3].ID, "message too large", true); err != nil { // parked
		t.Fatal(err)
	}
	left := mine()
	if len(left) != 1 || left[0].ID != pending[2].ID {
		t.Fatalf("after marking, only the retryable failure stays pending: %+v", left)
	}
	var attempts int
	var lastErr *string
	_ = pool(t).QueryRow(ctx, `SELECT attempts, last_error FROM outbox_events WHERE id = $1::uuid`, pending[2].ID).Scan(&attempts, &lastErr)
	if attempts != 1 || lastErr == nil || *lastErr != "broker unavailable" {
		t.Errorf("attempts=%d last_error=%v", attempts, lastErr)
	}
	// Marking an already published row again changes nothing.
	if err := s.MarkPublished(ctx, []string{pending[0].ID}); err != nil {
		t.Fatal(err)
	}

	st, err := s.OutboxStats(ctx)
	if err != nil || st.Pending < 1 || st.Dead < 1 || st.OldestAgeSec < 0 {
		t.Fatalf("stats = %+v err=%v", st, err)
	}

	if _, err := pool(t).Exec(ctx, `UPDATE outbox_events SET published_at = now() - interval '3 days' WHERE id = $1::uuid`, pending[0].ID); err != nil {
		t.Fatal(err)
	}
	n, err := s.PruneOutbox(ctx, time.Now().Add(-24*time.Hour), 1000)
	if err != nil || n < 1 {
		t.Fatalf("prune n=%d err=%v", n, err)
	}
	var exists bool
	_ = pool(t).QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM outbox_events WHERE id = $1::uuid)`, pending[0].ID).Scan(&exists)
	if exists {
		t.Error("an old published row must be pruned")
	}
	_ = pool(t).QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM outbox_events WHERE id = $1::uuid)`, pending[2].ID).Scan(&exists)
	if !exists {
		t.Error("an unpublished row must never be pruned")
	}
}

func TestOnlyOneLeaderAtATime(t *testing.T) {
	ctx := context.Background()
	key := time.Now().UnixNano() // private lock key: does not disturb a running worker
	l1, l2 := postgres.NewLeader(pool(t), key), postgres.NewLeader(pool(t), key)

	if ok, err := l1.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("first candidate: ok=%v err=%v", ok, err)
	}
	if err := l1.Alive(ctx); err != nil {
		t.Errorf("leader connection should be alive: %v", err)
	}
	if ok, err := l2.TryAcquire(ctx); err != nil || ok {
		t.Fatalf("a second candidate must not become leader: ok=%v err=%v", ok, err)
	}
	l1.Release()
	if err := l1.Alive(ctx); err == nil {
		t.Error("a released leader must report that it is not the leader")
	}
	if ok, err := l2.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("after release the standby takes over: ok=%v err=%v", ok, err)
	}
	l2.Release()
}

func TestProcessOnceDeduplicatesAndRollsBackFailures(t *testing.T) {
	s := store(t)
	ctx := context.Background()
	consumer := fmt.Sprintf("it-consumer-%d", time.Now().UnixNano())
	eventID := "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f99"
	key := consumer
	cleanOutbox(t, key)
	t.Cleanup(func() {
		_, _ = pool(t).Exec(context.Background(), `DELETE FROM consumed_events WHERE consumer LIKE $1`, consumer+"%")
	})

	effect := func(ctx context.Context, tx pgx.Tx) error {
		return s.InsertOutbox(ctx, tx, events.Outbound{Topic: "test.effect", Key: key, Type: "test", Payload: map[string]int{"n": 1}})
	}

	// A failing handler leaves nothing behind, not even the claim, so it can be retried.
	boom := fmt.Errorf("handler failed after writing")
	ran, err := s.ProcessOnce(ctx, consumer, eventID, func(ctx context.Context, tx pgx.Tx) error {
		if err := effect(ctx, tx); err != nil {
			return err
		}
		return boom
	})
	if ran || err == nil {
		t.Fatalf("ran=%v err=%v", ran, err)
	}
	if n := len(outboxFor(t, key)); n != 0 {
		t.Fatalf("a failed handler's effects must roll back, got %d rows", n)
	}

	ran, err = s.ProcessOnce(ctx, consumer, eventID, effect)
	if err != nil || !ran || len(outboxFor(t, key)) != 1 {
		t.Fatalf("retry: ran=%v err=%v rows=%d", ran, err, len(outboxFor(t, key)))
	}
	called := false
	ran, err = s.ProcessOnce(ctx, consumer, eventID, func(context.Context, pgx.Tx) error { called = true; return nil })
	if err != nil || ran || called {
		t.Fatalf("a duplicate must be skipped: ran=%v called=%v err=%v", ran, called, err)
	}
	// Another consumer of the same event is independent.
	if ran, err := s.ProcessOnce(ctx, consumer+"-other", eventID, func(context.Context, pgx.Tx) error { return nil }); err != nil || !ran {
		t.Fatalf("a different consumer processes the event itself: ran=%v err=%v", ran, err)
	}

	if _, err := pool(t).Exec(ctx, `UPDATE consumed_events SET processed_at = now() - interval '30 days' WHERE consumer = $1`, consumer); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PruneConsumed(ctx, time.Now().Add(-7*24*time.Hour), 1000); err != nil || n < 1 {
		t.Fatalf("prune n=%d err=%v", n, err)
	}
}

func TestNotifiableMembersSelection(t *testing.T) {
	s := store(t)
	sender, readIt, online, removed, late := mkActor(t, s), mkActor(t, s), mkActor(t, s), mkActor(t, s), mkActor(t, s)
	conv := mkGroupOf(t, s, sender, readIt, online, removed)
	cleanOutbox(t, conv)
	ctx := context.Background()

	m := send(t, s, conv, sender, "notify-key-0001", "hello").Message
	if _, err := s.ApplyCursors(ctx, nil, []domain.ReadMark{{UserID: readIt.user.ID, ConversationID: conv, UpToSeq: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMember(ctx, conv, removed.user.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddMembers(ctx, conv, []string{late.user.ID}, 10); err != nil { // joined after the message
		t.Fatal(err)
	}

	query := func(senderID string) []string {
		tx, err := pool(t).Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		got, err := s.NotifiableMembers(ctx, tx, conv, senderID, m.ID, m.Seq)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := query(sender.user.ID)
	if len(got) != 1 || got[0] != online.user.ID {
		t.Fatalf("only the unread, active, earlier-joined, non-sender member qualifies: %v", got)
	}
	// Without a sender (a system message) the sender-side member qualifies too.
	if got := query(""); len(got) != 2 {
		t.Fatalf("without a sender the original author qualifies as well: %v", got)
	}
	// A deleted message notifies nobody.
	if _, err := s.DeleteMessage(ctx, conv, m.ID, sender.user.ID); err != nil {
		t.Fatal(err)
	}
	if got := query(sender.user.ID); len(got) != 0 {
		t.Fatalf("a deleted message must not notify anyone: %v", got)
	}
}

func TestStoredEventsMatchTheEnvelopeContract(t *testing.T) {
	s := store(t)
	a, b := mkActor(t, s), mkActor(t, s)
	conv := mkGroupOf(t, s, a, b)
	cleanOutbox(t, conv)
	m := send(t, s, conv, a, "contract-key-001", "x").Message

	pending, err := s.PendingOutbox(context.Background(), 5000)
	if err != nil {
		t.Fatal(err)
	}
	var row *events.OutboxRow
	for i := range pending {
		if pending[i].Key == conv {
			row = &pending[i]
		}
	}
	if row == nil {
		t.Fatal("the new message's event is not pending")
	}
	env := events.Envelope{EventID: row.ID, Type: row.Type, SchemaVersion: events.SchemaVersion, OccurredAt: row.CreatedAt, Producer: "it", Key: row.Key, Payload: row.Payload}
	b2, err := env.Encode()
	if err != nil {
		t.Fatalf("a stored row must always form a valid envelope: %v", err)
	}
	got, err := events.Decode(b2)
	if err != nil {
		t.Fatal(err)
	}
	var p events.MessageCreated
	if err := json.Unmarshal(got.Payload, &p); err != nil || p.MessageID != m.ID {
		t.Fatalf("payload = %+v err=%v", p, err)
	}
}
