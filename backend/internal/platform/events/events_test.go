package events

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const goodID = "0198a4c2-7d3e-7a10-8f21-3b9d1c2e4f60"

func valid() Envelope {
	return Envelope{
		EventID: goodID, Type: TypeMessageCreated, SchemaVersion: SchemaVersion, OccurredAt: time.Now().UTC(),
		Producer: "test", Key: "conv-1", Payload: json.RawMessage(`{"message_id":"m"}`),
	}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	b, err := valid().Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil || got.EventID != goodID || got.Type != TypeMessageCreated || got.Key != "conv-1" {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}

func TestDecodeRejectsMalformedAndUnsupported(t *testing.T) {
	cases := map[string]func(*Envelope){
		"bad event id":  func(e *Envelope) { e.EventID = "not-a-uuid" },
		"no type":       func(e *Envelope) { e.Type = "" },
		"no version":    func(e *Envelope) { e.SchemaVersion = 0 },
		"no key":        func(e *Envelope) { e.Key = "" },
		"no timestamp":  func(e *Envelope) { e.OccurredAt = time.Time{} },
		"empty payload": func(e *Envelope) { e.Payload = nil },
		"null payload":  func(e *Envelope) { e.Payload = json.RawMessage("null") },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			e := valid()
			mutate(&e)
			b, _ := json.Marshal(e)
			if _, err := Decode(b); !errors.Is(err, ErrMalformed) {
				t.Fatalf("want ErrMalformed, got %v", err)
			}
			if _, err := e.Encode(); err == nil {
				t.Error("Encode must refuse an invalid envelope")
			}
		})
	}
	for _, raw := range []string{"", "not json", "[]", `"str"`} {
		if _, err := Decode([]byte(raw)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%q: %v", raw, err)
		}
	}
	future := valid()
	future.SchemaVersion = SchemaVersion + 1
	b, _ := json.Marshal(future)
	if _, err := Decode(b); !errors.Is(err, ErrUnsupportedVersion) {
		t.Errorf("newer schema must be unsupported, got %v", err)
	}
}

func TestDecodeToleratesUnknownFieldsForForwardCompatibility(t *testing.T) {
	e := valid()
	b, _ := json.Marshal(e)
	withExtra := strings.Replace(string(b), `"producer"`, `"added_in_v1_1":true,"producer"`, 1)
	if _, err := Decode([]byte(withExtra)); err != nil {
		t.Fatalf("additive changes within a version must be accepted: %v", err)
	}
}

func TestPermanentErrors(t *testing.T) {
	base := errors.New("record too large")
	p := Permanent(base)
	if !IsPermanent(p) || !errors.Is(p, base) || p.Error() != base.Error() {
		t.Errorf("permanent wrapper: %v", p)
	}
	wrapped := errors.Join(errors.New("context"), p)
	if !IsPermanent(wrapped) {
		t.Error("IsPermanent must see through wrapping")
	}
	if IsPermanent(base) {
		t.Error("a plain error is not permanent")
	}
}

func TestPayloadsCarryNoMessageBody(t *testing.T) {
	// Guard against accidentally adding content to events (ADR-004): the payload types must not
	// have a body field.
	for name, v := range map[string]any{"created": MessageCreated{}, "updated": MessageUpdated{}, "notify": NotificationRequested{}} {
		b, _ := json.Marshal(v)
		if strings.Contains(strings.ToLower(string(b)), "body") || strings.Contains(string(b), "content") {
			t.Errorf("%s payload must not carry message content: %s", name, b)
		}
	}
}
