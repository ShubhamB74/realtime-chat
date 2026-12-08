// Package events defines the Kafka event contract (docs/event-catalog.md) and the transport-
// independent machinery around it: the envelope, payloads, and the consumer runner with
// idempotent processing, retries and dead-lettering (ADR-012).
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// SchemaVersion is the envelope/payload version this build produces and understands. Changes
// within a version are additive only; a breaking change creates a new versioned topic (ADR-003).
const SchemaVersion = 1

// Topics. The ".v1" suffix is the schema generation; ".dlq" is appended for dead letters.
const (
	TopicMessageCreated        = "chat.message.created.v1"
	TopicMessageUpdated        = "chat.message.updated.v1"
	TopicNotificationRequested = "chat.notification.requested.v1"
)

// Event types (the envelope's "type").
const (
	TypeMessageCreated        = "message.created"
	TypeMessageUpdated        = "message.updated"
	TypeNotificationRequested = "notification.requested"
)

// Kafka record headers carried next to the JSON envelope so consumers can route without parsing.
const (
	HeaderEventID       = "event_id"
	HeaderType          = "type"
	HeaderSchemaVersion = "schema_version"
)

var (
	// ErrMalformed marks bytes that are not a valid envelope. Such records are dead-lettered.
	ErrMalformed = errors.New("malformed event")
	// ErrUnsupportedVersion marks an envelope from a newer, incompatible schema generation.
	ErrUnsupportedVersion = errors.New("unsupported event schema version")
)

// PermanentError marks a failure that retrying cannot fix. The runner dead-letters immediately,
// and the outbox publisher marks the row dead instead of retrying forever.
type PermanentError struct{ Err error }

func (e PermanentError) Error() string { return e.Err.Error() }
func (e PermanentError) Unwrap() error { return e.Err }

// Permanent wraps err as non-retryable.
func Permanent(err error) error { return PermanentError{Err: err} }

// IsPermanent reports whether err is, or wraps, a PermanentError.
func IsPermanent(err error) bool {
	var p PermanentError
	return errors.As(err, &p)
}

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Envelope wraps every event. EventID is the outbox row id and is stable across republishing,
// which is what makes consumer deduplication possible.
type Envelope struct {
	EventID       string          `json:"event_id"`
	Type          string          `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Producer      string          `json:"producer"`
	Key           string          `json:"key"`
	Payload       json.RawMessage `json:"payload"`
}

// Validate checks the envelope's own fields (not the payload).
func (e Envelope) Validate() error {
	switch {
	case !uuidRe.MatchString(e.EventID):
		return fmt.Errorf("%w: event_id is not a UUID", ErrMalformed)
	case e.Type == "":
		return fmt.Errorf("%w: missing type", ErrMalformed)
	case e.SchemaVersion < 1:
		return fmt.Errorf("%w: missing schema_version", ErrMalformed)
	case e.Key == "":
		return fmt.Errorf("%w: missing key", ErrMalformed)
	case e.OccurredAt.IsZero():
		return fmt.Errorf("%w: missing occurred_at", ErrMalformed)
	case len(e.Payload) == 0 || string(e.Payload) == "null":
		return fmt.Errorf("%w: missing payload", ErrMalformed)
	}
	return nil
}

// Encode serializes the envelope after validating it.
func (e Envelope) Encode() ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// Decode parses and validates an envelope. It returns ErrMalformed or ErrUnsupportedVersion
// (wrapped) for records that must be dead-lettered.
func Decode(b []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return Envelope{}, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if err := e.Validate(); err != nil {
		return Envelope{}, err
	}
	if e.SchemaVersion > SchemaVersion {
		return Envelope{}, fmt.Errorf("%w: got %d, understand up to %d", ErrUnsupportedVersion, e.SchemaVersion, SchemaVersion)
	}
	return e, nil
}

// ---- payloads (identifiers and counters only; never message bodies, ADR-004) -------------------

// MessageCreated is emitted in the transaction that stores a new message.
type MessageCreated struct {
	MessageID      string    `json:"message_id"`
	ConversationID string    `json:"conversation_id"`
	SenderID       *string   `json:"sender_id"`
	Seq            int64     `json:"seq"`
	ModSeq         int64     `json:"mod_seq"`
	CreatedAt      time.Time `json:"created_at"`
}

// MessageUpdated is emitted when a message is edited or deleted. Consumers that hold derived
// data (search, embeddings) use it to refresh or purge; they fetch current content themselves.
type MessageUpdated struct {
	MessageID      string     `json:"message_id"`
	ConversationID string     `json:"conversation_id"`
	SenderID       *string    `json:"sender_id"`
	Seq            int64      `json:"seq"`
	ModSeq         int64      `json:"mod_seq"`
	Deleted        bool       `json:"deleted"`
	EditedAt       *time.Time `json:"edited_at"`
	DeletedAt      *time.Time `json:"deleted_at"`
}

// NotificationRequested asks the notification service to notify a user about a message. It
// carries no content: the notifier decides what a notification may reveal.
type NotificationRequested struct {
	UserID         string `json:"user_id"`
	ConversationID string `json:"conversation_id"`
	MessageID      string `json:"message_id"`
	Seq            int64  `json:"seq"`
	Reason         string `json:"reason"` // "offline_message"
}

// Outbound is an event to be written to the outbox inside a transaction.
type Outbound struct {
	Topic   string
	Key     string
	Type    string
	Payload any
}

// OutboxRow is a stored outbox record as the publisher sees it.
type OutboxRow struct {
	ID        string
	Topic     string
	Key       string
	Type      string
	Payload   []byte
	CreatedAt time.Time
}

// OutboxStats describes the outbox backlog (the main health signal of the pipeline).
type OutboxStats struct {
	Pending      int64
	OldestAgeSec float64
	Dead         int64
}
