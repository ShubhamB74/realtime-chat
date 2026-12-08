package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"realtime-chat/backend/internal/domain"
	"realtime-chat/backend/internal/platform/events"
)

// OutboxLeaderKey is the PostgreSQL advisory lock key held by the one active outbox publisher
// ("OUTBOX" in ASCII). Running a single publisher at a time keeps events in commit order.
const OutboxLeaderKey int64 = 0x4f55424f4f58

// insertOutbox writes an event in the caller's transaction, which is what makes the outbox
// transactional: the event exists if and only if the change it describes committed.
func insertOutbox(ctx context.Context, tx pgx.Tx, o events.Outbound) error {
	payload, err := json.Marshal(o.Payload)
	if err != nil {
		return fmt.Errorf("encode outbox payload: %w", err)
	}
	// The payload travels as text and is cast in SQL, which avoids driver-specific JSON encoding rules.
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (topic, key, event_type, payload) VALUES ($1, $2, $3, $4::text::jsonb)`,
		o.Topic, o.Key, o.Type, string(payload)); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// InsertOutbox lets consumers add follow-up events inside their processing transaction
// (consume, process and produce atomically).
func (s *Store) InsertOutbox(ctx context.Context, tx pgx.Tx, o events.Outbound) error {
	return insertOutbox(ctx, tx, o)
}

func messageCreatedEvent(m domain.Message) events.Outbound {
	return events.Outbound{
		Topic: events.TopicMessageCreated, Key: m.ConversationID, Type: events.TypeMessageCreated,
		Payload: events.MessageCreated{
			MessageID: m.ID, ConversationID: m.ConversationID, SenderID: m.SenderID,
			Seq: m.Seq, ModSeq: m.ModSeq, CreatedAt: m.CreatedAt,
		},
	}
}

func messageUpdatedEvent(m domain.Message) events.Outbound {
	return events.Outbound{
		Topic: events.TopicMessageUpdated, Key: m.ConversationID, Type: events.TypeMessageUpdated,
		Payload: events.MessageUpdated{
			MessageID: m.ID, ConversationID: m.ConversationID, SenderID: m.SenderID,
			Seq: m.Seq, ModSeq: m.ModSeq, Deleted: m.DeletedAt != nil, EditedAt: m.EditedAt, DeletedAt: m.DeletedAt,
		},
	}
}

// ---- publisher side ----------------------------------------------------------------------------

// PendingOutbox returns the oldest unpublished, non-dead rows. Only the leader (advisory lock)
// calls this, so no row locking is needed.
func (s *Store) PendingOutbox(ctx context.Context, limit int) ([]events.OutboxRow, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id::text, topic, key, event_type, payload::text, created_at
		 FROM outbox_events WHERE published_at IS NULL AND dead_at IS NULL
		 ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("pending outbox: %w", err)
	}
	defer rows.Close()
	var out []events.OutboxRow
	for rows.Next() {
		var r events.OutboxRow
		var payload string
		if err := rows.Scan(&r.ID, &r.Topic, &r.Key, &r.Type, &payload, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan outbox row: %w", err)
		}
		r.Payload = []byte(payload)
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarkPublished records that Kafka acknowledged these events.
func (s *Store) MarkPublished(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE outbox_events SET published_at = now(), attempts = attempts + 1
		 WHERE id = ANY($1::text[]::uuid[]) AND published_at IS NULL`, ids)
	if err != nil {
		return fmt.Errorf("mark published: %w", err)
	}
	return nil
}

// MarkFailed records a failed publish attempt; dead=true parks the row permanently (Kafka
// rejected it in a way retrying cannot fix).
func (s *Store) MarkFailed(ctx context.Context, id, errText string, dead bool) error {
	if len(errText) > 500 {
		errText = errText[:500]
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE outbox_events
		 SET attempts = attempts + 1, last_error = $2, dead_at = CASE WHEN $3 THEN now() ELSE dead_at END
		 WHERE id = $1::uuid AND published_at IS NULL`, id, errText, dead)
	if err != nil {
		return fmt.Errorf("mark failed: %w", err)
	}
	return nil
}

// PruneOutbox deletes published rows older than before (at most limit per call).
func (s *Store) PruneOutbox(ctx context.Context, before time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM outbox_events WHERE id IN (
		   SELECT id FROM outbox_events WHERE published_at IS NOT NULL AND published_at < $1 LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("prune outbox: %w", err)
	}
	return tag.RowsAffected(), nil
}

// PruneConsumed deletes deduplication records older than before (keep them longer than the
// topics' retention so late redeliveries are still recognized).
func (s *Store) PruneConsumed(ctx context.Context, before time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM consumed_events WHERE (consumer, event_id) IN (
		   SELECT consumer, event_id FROM consumed_events WHERE processed_at < $1 LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("prune consumed events: %w", err)
	}
	return tag.RowsAffected(), nil
}

// OutboxStats reports the backlog: pending rows, age of the oldest, and dead rows.
func (s *Store) OutboxStats(ctx context.Context) (events.OutboxStats, error) {
	var st events.OutboxStats
	err := s.pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE published_at IS NULL AND dead_at IS NULL),
		        COALESCE(extract(epoch FROM now() - min(created_at) FILTER (WHERE published_at IS NULL AND dead_at IS NULL)), 0)::float8,
		        count(*) FILTER (WHERE dead_at IS NOT NULL)
		 FROM outbox_events`).Scan(&st.Pending, &st.OldestAgeSec, &st.Dead)
	if err != nil {
		return events.OutboxStats{}, fmt.Errorf("outbox stats: %w", err)
	}
	return st, nil
}

// ---- consumer side -----------------------------------------------------------------------------

// ProcessOnce claims (consumer, eventID) and runs fn in the same transaction (events.Store).
// If the claim already exists the event was processed before: fn is not called and ran is false.
// If fn fails the whole transaction, including the claim, is rolled back so the event can be retried.
func (s *Store) ProcessOnce(ctx context.Context, consumer, eventID string, fn func(ctx context.Context, tx pgx.Tx) error) (bool, error) {
	ran := false
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO consumed_events (consumer, event_id) VALUES ($1, $2::uuid) ON CONFLICT DO NOTHING`, consumer, eventID)
		if err != nil {
			return fmt.Errorf("claim event: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil // already processed
		}
		if err := fn(ctx, tx); err != nil {
			return err
		}
		ran = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return ran, nil
}

// NotifiableMembers returns the members who should be told about a message: active, not the
// sender, joined before the message, not yet read past it, and only if the message still exists.
func (s *Store) NotifiableMembers(ctx context.Context, tx pgx.Tx, convID, senderID, messageID string, seq int64) ([]string, error) {
	var sender *string
	if senderID != "" {
		sender = &senderID
	}
	rows, err := tx.Query(ctx,
		`SELECT m.user_id::text FROM conversation_members m
		 WHERE m.conversation_id = $1::uuid AND m.removed_at IS NULL
		   AND ($2::uuid IS NULL OR m.user_id <> $2::uuid)
		   AND m.read_seq < $3 AND m.joined_seq < $3
		   AND EXISTS (SELECT 1 FROM messages x WHERE x.id = $4::uuid AND x.deleted_at IS NULL)`,
		convID, sender, seq, messageID)
	if err != nil {
		return nil, fmt.Errorf("notifiable members: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan member: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// ---- leader election ---------------------------------------------------------------------------

// Leader implements outbox leadership with a session-level PostgreSQL advisory lock held on a
// dedicated connection. If the process or connection dies, PostgreSQL releases the lock and
// another instance takes over. (A deposed leader can still finish one in-flight batch; the
// resulting duplicates are harmless because consumers deduplicate.)
type Leader struct {
	pool *pgxpool.Pool
	key  int64
	conn *pgxpool.Conn
}

// NewLeader returns a Leader for key.
func NewLeader(pool *pgxpool.Pool, key int64) *Leader { return &Leader{pool: pool, key: key} }

// TryAcquire attempts to become the leader without waiting.
func (l *Leader) TryAcquire(ctx context.Context) (bool, error) {
	conn, err := l.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire connection: %w", err)
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, l.key).Scan(&ok); err != nil {
		conn.Release()
		return false, fmt.Errorf("try advisory lock: %w", err)
	}
	if !ok {
		conn.Release()
		return false, nil
	}
	l.conn = conn
	return true, nil
}

// Alive checks that the lock-holding connection still works.
func (l *Leader) Alive(ctx context.Context) error {
	if l.conn == nil {
		return fmt.Errorf("not the leader")
	}
	var one int
	if err := l.conn.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil {
		return fmt.Errorf("leader connection lost: %w", err)
	}
	return nil
}

// Release gives up leadership. If the unlock cannot be confirmed the connection is closed
// instead of returned to the pool, so a lock can never leak into a reused connection.
func (l *Leader) Release() {
	if l.conn == nil {
		return
	}
	conn := l.conn
	l.conn = nil
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var released bool
	if err := conn.QueryRow(ctx, `SELECT pg_advisory_unlock($1)`, l.key).Scan(&released); err != nil || !released {
		_ = conn.Hijack().Close(ctx)
		return
	}
	conn.Release()
}
