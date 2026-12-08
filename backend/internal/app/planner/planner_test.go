package planner

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"realtime-chat/backend/internal/platform/events"
)

type fakeStore struct {
	members []string
	err     error
	asked   struct {
		conv, sender, msg string
		seq               int64
	}
	out    []events.Outbound
	insErr error
}

func (f *fakeStore) NotifiableMembers(_ context.Context, _ pgx.Tx, conv, sender, msg string, seq int64) ([]string, error) {
	f.asked.conv, f.asked.sender, f.asked.msg, f.asked.seq = conv, sender, msg, seq
	return f.members, f.err
}
func (f *fakeStore) InsertOutbox(_ context.Context, _ pgx.Tx, o events.Outbound) error {
	if f.insErr != nil {
		return f.insErr
	}
	f.out = append(f.out, o)
	return nil
}

type fakePresence struct {
	online map[string]bool
	err    error
}

func (f fakePresence) Online(context.Context, []string) (map[string]bool, error) {
	return f.online, f.err
}

func envelope(t *testing.T, payload any) events.Envelope {
	t.Helper()
	b, _ := json.Marshal(payload)
	return events.Envelope{EventID: "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f01", Type: events.TypeMessageCreated, SchemaVersion: 1,
		OccurredAt: time.Now(), Key: "conv", Payload: b}
}

func created() events.MessageCreated {
	sender := "sender-1"
	return events.MessageCreated{MessageID: "m1", ConversationID: "c1", SenderID: &sender, Seq: 7, ModSeq: 7, CreatedAt: time.Now()}
}

func TestOfflineRecipientsGetANotificationRequestAndOnlineOnesDoNot(t *testing.T) {
	st := &fakeStore{members: []string{"alice", "bob", "carol"}}
	pl := &Planner{Store: st, Presence: fakePresence{online: map[string]bool{"bob": true}}}
	if err := pl.Handle(context.Background(), nil, envelope(t, created())); err != nil {
		t.Fatal(err)
	}
	if len(st.out) != 2 {
		t.Fatalf("want requests for alice and carol, got %+v", st.out)
	}
	for i, want := range []string{"alice", "carol"} {
		o := st.out[i]
		p, ok := o.Payload.(events.NotificationRequested)
		if !ok || o.Topic != events.TopicNotificationRequested || o.Type != events.TypeNotificationRequested || o.Key != want {
			t.Fatalf("outbound %d = %+v", i, o)
		}
		if p.UserID != want || p.ConversationID != "c1" || p.MessageID != "m1" || p.Seq != 7 || p.Reason != ReasonOfflineMessage {
			t.Errorf("payload %d = %+v", i, p)
		}
	}
	if st.asked.sender != "sender-1" || st.asked.seq != 7 || st.asked.msg != "m1" {
		t.Errorf("the recipient query must exclude the sender and bound by seq: %+v", st.asked)
	}
}

func TestEveryoneOnlineMeansNoRequests(t *testing.T) {
	st := &fakeStore{members: []string{"alice"}}
	pl := &Planner{Store: st, Presence: fakePresence{online: map[string]bool{"alice": true}}}
	if err := pl.Handle(context.Background(), nil, envelope(t, created())); err != nil || len(st.out) != 0 {
		t.Fatalf("err=%v out=%v", err, st.out)
	}
}

func TestNoNotifiableMembersMeansNoWorkAndNoPresenceLookup(t *testing.T) {
	st := &fakeStore{}
	pl := &Planner{Store: st, Presence: fakePresence{err: errors.New("must not be called")}}
	if err := pl.Handle(context.Background(), nil, envelope(t, created())); err != nil || len(st.out) != 0 {
		t.Fatalf("err=%v out=%v", err, st.out)
	}
}

func TestPresenceOutageFailsSafeByNotifying(t *testing.T) {
	st := &fakeStore{members: []string{"alice", "bob"}}
	pl := &Planner{Store: st, Presence: fakePresence{err: errors.New("redis down")}}
	if err := pl.Handle(context.Background(), nil, envelope(t, created())); err != nil {
		t.Fatalf("a presence outage must not fail (and dead-letter) the event: %v", err)
	}
	if len(st.out) != 2 {
		t.Fatalf("with presence unknown everyone is treated as offline: %+v", st.out)
	}
}

func TestDatabaseErrorsAreRetryable(t *testing.T) {
	st := &fakeStore{err: errors.New("connection reset")}
	err := (&Planner{Store: st, Presence: fakePresence{}}).Handle(context.Background(), nil, envelope(t, created()))
	if err == nil || events.IsPermanent(err) {
		t.Fatalf("want a retryable error, got %v", err)
	}
	st = &fakeStore{members: []string{"alice"}, insErr: errors.New("deadlock detected")}
	err = (&Planner{Store: st, Presence: fakePresence{}}).Handle(context.Background(), nil, envelope(t, created()))
	if err == nil || events.IsPermanent(err) {
		t.Fatalf("an outbox insert failure must be retried (the transaction rolls back): %v", err)
	}
}

func TestInvalidPayloadsAreDeadLetteredNotRetried(t *testing.T) {
	for name, payload := range map[string]any{
		"empty object": map[string]any{}, "no seq": map[string]any{"message_id": "m", "conversation_id": "c"},
		"wrong types": map[string]any{"message_id": 5},
	} {
		t.Run(name, func(t *testing.T) {
			err := (&Planner{Store: &fakeStore{}, Presence: fakePresence{}}).Handle(context.Background(), nil, envelope(t, payload))
			if err == nil || !events.IsPermanent(err) {
				t.Fatalf("want a permanent error, got %v", err)
			}
		})
	}
}

func TestSystemMessagesWithoutASenderStillNotifyEveryone(t *testing.T) {
	m := created()
	m.SenderID = nil
	st := &fakeStore{members: []string{"alice"}}
	if err := (&Planner{Store: st, Presence: fakePresence{}}).Handle(context.Background(), nil, envelope(t, m)); err != nil || len(st.out) != 1 {
		t.Fatalf("err=%v out=%v", err, st.out)
	}
	if st.asked.sender != "" {
		t.Errorf("sender = %q", st.asked.sender)
	}
}
