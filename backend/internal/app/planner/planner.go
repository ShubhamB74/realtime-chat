// Package planner is the first derived pipeline on the event stream: for every new message it
// decides which recipients are offline and asks for them to be notified. It only PLANS: it emits
// "notification.requested" events (through the outbox, in the same transaction as its
// deduplication claim) and never sends anything. Delivering notifications, user preferences and
// push-provider integration arrive in Phase 5.
package planner

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"realtime-chat/backend/internal/platform/events"
)

// Store reads recipients and writes follow-up events inside the handler's transaction.
type Store interface {
	NotifiableMembers(ctx context.Context, tx pgx.Tx, convID, senderID, messageID string, seq int64) ([]string, error)
	InsertOutbox(ctx context.Context, tx pgx.Tx, o events.Outbound) error
}

// Presence tells which users have a live connection on any gateway (the Redis registry).
type Presence interface {
	Online(ctx context.Context, userIDs []string) (map[string]bool, error)
}

// Planner handles message.created events.
type Planner struct {
	Store    Store
	Presence Presence
	Log      *slog.Logger
}

// Reason recorded on notification requests.
const ReasonOfflineMessage = "offline_message"

// Handle implements events.Handler for message.created.
func (p *Planner) Handle(ctx context.Context, tx pgx.Tx, env events.Envelope) error {
	var m events.MessageCreated
	if err := json.Unmarshal(env.Payload, &m); err != nil || m.MessageID == "" || m.ConversationID == "" || m.Seq < 1 {
		return events.Permanent(fmt.Errorf("invalid message.created payload"))
	}
	sender := ""
	if m.SenderID != nil {
		sender = *m.SenderID
	}
	candidates, err := p.Store.NotifiableMembers(ctx, tx, m.ConversationID, sender, m.MessageID, m.Seq)
	if err != nil {
		return err // retryable: the database may be briefly unavailable
	}
	if len(candidates) == 0 {
		return nil
	}

	online, err := p.Presence.Online(ctx, candidates)
	if err != nil {
		// Redis is best effort. Failing here would dead-letter events during a Redis outage;
		// over-notifying (treating everyone as offline) is the safer failure than losing them.
		if p.Log != nil {
			p.Log.Warn("presence lookup failed; treating recipients as offline", slog.String("error", err.Error()))
		}
		online = nil
	}
	for _, user := range candidates {
		if online[user] {
			continue // already receiving it live
		}
		err := p.Store.InsertOutbox(ctx, tx, events.Outbound{
			Topic: events.TopicNotificationRequested, Key: user, Type: events.TypeNotificationRequested,
			Payload: events.NotificationRequested{
				UserID: user, ConversationID: m.ConversationID, MessageID: m.MessageID, Seq: m.Seq, Reason: ReasonOfflineMessage,
			},
		})
		if err != nil {
			return err
		}
	}
	return nil
}
