# Event Catalog

Status: Phase 4B. Events are produced through the transactional outbox (ADR-012) and published to Kafka. The authoritative definitions are the Go types in `backend/internal/platform/events/events.go`; this catalog must change in the same commit as they do.

## Envelope (the Kafka record value, JSON)
| Field | Meaning |
|---|---|
| `event_id` | UUID; the outbox row id. **Stable across republishing**: consumers deduplicate on it |
| `type` | event type, for example `message.created` |
| `schema_version` | integer; this build produces and understands version 1 |
| `occurred_at` | when the change committed (the outbox row's creation time), UTC |
| `producer` | the worker instance that published it |
| `key` | the partition key (also the Kafka record key) |
| `payload` | type-specific object (below) |

Kafka headers repeat `event_id`, `type` and `schema_version` so consumers can route without parsing the body. Dead-lettered records add `dlq_error`, `dlq_attempts`, `dlq_source_topic`, `dlq_source_partition`, `dlq_source_offset`, `dlq_failed_at`.

## Topics
| Topic | Event type | Key | Producer | Consumers | Payload |
|---|---|---|---|---|---|
| `chat.message.created.v1` | `message.created` | `conversation_id` | message write transaction | planner (Phase 4B); notifications, AI (later) | `message_id`, `conversation_id`, `sender_id`, `seq`, `mod_seq`, `created_at` |
| `chat.message.updated.v1` | `message.updated` | `conversation_id` | edit and delete transactions | none yet; AI purge/re-embed (Phase 7) | `message_id`, `conversation_id`, `sender_id`, `seq`, `mod_seq`, `deleted`, `edited_at`, `deleted_at` |
| `chat.notification.requested.v1` | `notification.requested` | `user_id` | planner (through the outbox) | none yet; notification service (Phase 5) | `user_id`, `conversation_id`, `message_id`, `seq`, `reason` (`offline_message`) |
| `<topic>.dlq` | (original record) | (original key) | consumer runner | operators | the unchanged original value plus the `dlq_*` headers |

Retention: 7 days (main), 30 days (dead letters). Partitions: 12 by default (configurable), 3 for dead letters.

## Rules
- **No message content in events** (ADR-004). Payloads hold identifiers and counters; consumers fetch content they are authorized to read.
- **Compatibility:** within a schema version only additive changes are allowed (new optional fields). Consumers ignore unknown fields and unknown event types. A breaking change creates a new versioned topic (`...v2`); a consumer that meets a *newer* `schema_version` than it understands dead-letters the record instead of guessing.
- **Delivery is at least once.** The same event can arrive more than once (publisher crash, rebalance, replay). Consumers must be idempotent on `event_id`; the runner provides this for database effects (`consumed_events`).
- **Ordering:** Kafka keeps order per key *per partition* only while a single publisher and healthy brokers allow it. It is **not** the ordering authority: use `seq` and `mod_seq` (ADR-003).
- **Retention vs replay:** a new consumer group replays everything retained (7 days).

## Planned events (not produced yet)
`chat.receipt.updated.v1` (coalesced receipts), `chat.presence.changed.v1` (sampled), `chat.membership.changed.v1`, `chat.media.uploaded.v1` (Phase 5), `chat.ai.message.received.v1` (Phase 7). Each is added together with its first consumer.

## Operations
- Create topics: `make kafka-topics` (development; the worker also does it at startup when `ENSURE_TOPICS_ON_START` is true, which defaults to false in production).
- Inspect events and dead letters: Kafka UI at http://127.0.0.1:8081 (`make up-streaming`).
- Outbox backlog: the worker logs `outbox backlog` (pending, oldest age in seconds, dead rows) every 30 s. Rows with `dead_at` set were rejected by Kafka permanently and need attention.
