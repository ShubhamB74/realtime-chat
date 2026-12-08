-- +goose Up
-- Transactional outbox (ADR-003, ADR-012): a row is inserted in the SAME transaction as the change
-- it describes (a new message, an edit, a delete), so an event exists if and only if the change
-- committed. A publisher (one active at a time) copies rows to Kafka and marks them published
-- only after the broker acknowledged them. Duplicates are possible and expected; consumers
-- deduplicate on the event id (this row's id).
CREATE TABLE outbox_events (
    id           uuid        PRIMARY KEY DEFAULT uuidv7(),
    topic        text        NOT NULL,
    key          text        NOT NULL, -- Kafka partition key: conversation id (messages) or user id (notifications)
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL, -- identifiers and counters only, never message bodies (ADR-004)
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    dead_at      timestamptz,          -- set when Kafka rejects the record permanently (for example too large)
    attempts     integer     NOT NULL DEFAULT 0,
    last_error   text,
    CONSTRAINT outbox_not_both_published_and_dead CHECK (published_at IS NULL OR dead_at IS NULL),
    CONSTRAINT outbox_topic_not_empty CHECK (char_length(topic) > 0),
    CONSTRAINT outbox_key_not_empty   CHECK (char_length(key) > 0)
);

-- The publisher's work queue: unpublished, not dead, oldest first.
CREATE INDEX outbox_pending_idx ON outbox_events (id) WHERE published_at IS NULL AND dead_at IS NULL;
-- Retention cleanup of published rows.
CREATE INDEX outbox_published_idx ON outbox_events (published_at) WHERE published_at IS NOT NULL;

-- Idempotent consumers: a consumer claims (consumer, event_id) in the same transaction as its
-- effects, so an event delivered twice has its effects applied once.
CREATE TABLE consumed_events (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
CREATE INDEX consumed_events_processed_idx ON consumed_events (processed_at);

-- +goose Down
DROP TABLE consumed_events;
DROP TABLE outbox_events;
