# ADR-012: Transactional outbox, Kafka pipeline and idempotent consumers (Phase 4B)

Status: Proposed (Phase 4B). Implements the reliable path of ADR-003 and ADR-005.
Date: 2026-11-17

## Context
ADR-005 split delivery into a best-effort live path (Redis, Phase 4A) and a reliable path that feeds derived pipelines (notifications, media, AI). The reliable path must never lose an accepted message, tolerate worker and broker outages, and survive duplicates, without ever slowing or blocking message acceptance.

## Decisions
**Outbox (producer side)**
1. Events are written to `outbox_events` **in the same transaction** as the change they describe: a new message (`message.created`), an edit or delete (`message.updated`). A retry that returns the original message, a refused write, and a no-op delete write nothing. Membership, receipt and presence events are deliberately **not** emitted yet: no consumer needs them, and they will be added together with their first consumer.
2. Payloads carry identifiers and counters only, **never message bodies** (ADR-004). Consumers fetch content they are authorized to read.
3. The outbox row id (a UUIDv7) is the **event id**, stable across republishing; it is what consumers deduplicate on.

**Publisher (the relay)**
4. One publisher is active at a time, elected with a **PostgreSQL advisory lock** on a dedicated connection. If the process or connection dies, PostgreSQL releases the lock and a standby takes over. One publisher keeps events in commit order; throughput is far above the assumed load (about 60 messages/s peak).
5. It reads the oldest unpublished rows (default batch 100, poll 200 ms), produces them with `acks=all` and the idempotent producer, and marks a row published **only after the broker acknowledged it**. A crash between acknowledgement and mark publishes the row again: delivery is **at least once**.
6. Failure handling: broker or network errors are retried with backoff and never count against a row. Errors Kafka classifies as non-retriable (for example a record that is too large) **park** the row (`dead_at`, `last_error`) so one bad row cannot block the queue; a row that cannot even form a valid envelope is parked too. Published rows are deleted after 24 h; the backlog (pending, oldest age, dead) is logged every 30 s.

**Consumers**
7. A consumer **commits an offset only after the event was processed or dead-lettered** (manual commit, at-least-once).
8. **Idempotent processing:** `consumed_events(consumer, event_id)` is claimed in the **same transaction** as the handler's database effects. A redelivered event finds the claim and is skipped; a failing handler rolls back its effects and its claim together. Effects outside the database must be idempotent on their own.
9. Retries: a failing handler is retried with exponential backoff and jitter (default 5 attempts). Then the record goes to `<topic>.dlq` with headers (error, attempts, source topic/partition/offset, time) and the consumer moves on. Malformed envelopes and unsupported newer schema versions are dead-lettered immediately; handler errors marked permanent skip the retries. **If the dead-letter write itself fails the runner keeps retrying and does not commit**, so nothing is dropped silently. Unknown event types are skipped (forward compatible).
10. **Consume, process, produce:** a consumer that emits follow-up events writes them to the outbox inside its processing transaction. The follow-up exists if and only if the input was processed.

**First derived pipeline: the planner**
11. For each `message.created` it selects the members who should hear about it (active, not the sender, joined earlier, read position below the message, message not deleted), asks the Redis registry who is online, and writes `notification.requested` for every **offline** member. If the registry is unreachable it treats everyone as offline: over-notifying is safer than losing events. It plans only; sending, preferences and push providers are Phase 5.

**Topics and process**
12. Topics `chat.message.created.v1`, `chat.message.updated.v1`, `chat.notification.requested.v1` plus a `.dlq` companion each. Key = conversation id (users for notifications). Main topics: 12 partitions by default (6 in the dev compose), replication factor from config (1 in dev), 7-day retention; DLQs 3 partitions, 30 days. Partition counts are never changed on existing topics (that would remap keys). The worker creates topics at start only outside production; in production topic management is an operations decision.
13. A separate `worker` binary runs the roles `outbox` and `planner` (configurable). **The API never talks to Kafka**: if the worker or the broker is down, messaging is unaffected and the backlog waits in PostgreSQL.
14. Kafka client: **franz-go** (`github.com/twmb/franz-go`, with `kadm` and `kerr`). Pure Go, idempotent producer by default, maintained (its README shows v1.21.0; pkg.go.dev lists v1.20.7 from February 2026 as not the latest). Exact versions are resolved by `make deps` and recorded in `go.sum`. The client sits behind small adapters, so the relay and the runner are unit-tested without a broker.

## Consequences and limitations
- **Ordering:** per-conversation order in Kafka is *usually* preserved (single publisher, key = conversation id) but not guaranteed (leader handover, retries). Consumers must order by `seq` (ADR-003).
- **Delivery latency** of derived pipelines is poll interval plus produce plus consume: expected well under a second, **unmeasured** (target NFR-LAT-3: p95 below 5 s).
- **Head-of-line blocking:** a failing event delays the records behind it on its partition for the retry duration (bounded: 5 attempts, backoff up to 5 s) before it is dead-lettered.
- **Dead rows and dead letters need a human.** Nothing alerts on them yet (Phase 8 adds metrics); today they appear in logs and in the Kafka UI.
- **Leader failover can take time:** after a network partition PostgreSQL may need a while to notice the dead connection and free the lock. Duplicates during overlap are harmless.
- **A new consumer group starts at the beginning of the retained topic** (7 days) and replays it. Every consumer must therefore be idempotent and cheap to catch up.
- **Exactly-once effects exist only for database effects** in the consumer's own transaction.
- `notification.requested` has no consumer until Phase 5; events wait in the topic (7 days).
- Kafka authentication, TLS and ACLs are not configured (development uses plaintext); production must add them (docs/security.md).
- If the worker is down for long, `outbox_events` grows by one row per message and edit (a few hundred bytes each); it drains when the worker returns.

## Alternatives rejected
Publishing to Kafka inside the API request (dual write: a crash between database commit and publish loses events, a failed publish blocks acceptance); change data capture (Debezium: more infrastructure for this scale); `LISTEN/NOTIFY` as the delivery mechanism (not durable; at most an optimization to cut poll latency later); multiple concurrent publishers with row locks (`SKIP LOCKED`; scales further but reorders events); consumers committing before processing (loses events); retrying forever on poison events (blocks the partition).
