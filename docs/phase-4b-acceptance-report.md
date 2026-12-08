# Phase 4B Acceptance Report

Date: 2026-11-17. Status: **code written, NOT yet accepted.** Phases 1 to 4A were verified by the developer; Phase 4B has not been run by anyone. **No Kafka throughput or latency figures exist.**

## Authoring environment limits
Python and Node only. **No Go toolchain, PostgreSQL, Redis, Kafka, Docker or network access.** No Go code has been compiled, formatted, linted or run, and no broker has ever talked to this code.

**The authoring sandbox was reset in the middle of this phase** and the Phase 4B files were regenerated from scratch. Everything below was re-checked on the regenerated files; nothing is carried over from the earlier attempt. The patch for existing files was generated against a repository **reconstructed from my earlier phase deliveries**, not against your fixed copy.

## Applying the changes to your (already fixed) repository
You fixed errors in your copy that I cannot see, so replacing whole files would overwrite your fixes. The zip has three parts (see `APPLY.md` inside it):
- `new/`: files that did not exist before. Copy them in. (`docs/event-catalog.md` replaces your Phase 0 stub; `docs/updates/observability-4b-append.md` is a section to append to `docs/observability.md`.)
- `patches/phase4b.patch`: a unified diff for the **existing files this phase had to touch**. Apply from the repository root with `git apply --check patches/phase4b.patch` first (all or nothing), then `git apply --reject --whitespace=nowarn patches/phase4b.patch`, which applies every hunk that fits and writes a `.rej` file for any hunk that touches lines you changed, so your own fixes are never overwritten. (`patch -p1 < patches/phase4b.patch` behaves the same way.) Merge any `.rej` content by hand.
- `modified-full/`: complete copies of those files as a fallback. Using them overwrites your own fixes in those files.

If your fixes changed any function signature that 4B code calls, you will see compile errors in the new files; tell me what changed and I will adapt them. The 4B code relies on these existing APIs: `postgres.Store` (`NewStore`, `Connect`, the unexported `inTx` helper and `joinedSeq`-style helpers in the same package), `retry.Do/Backoff`, `httpx.NewServer/Chain/LocalURL`, `health.New/Check/AnyTCPCheck`, `redisstore.Connect/NewPresence`, `config` package helpers (`redact`, `env` in tests), and Phase 4A's `Store.ApplyCursors`, `mkActor/send/mkGroupOf/store/pool` test helpers.

## What was actually executed
| Check | Result |
|---|---|
| Static scan of the 84 Go files in the working tree (existing plus regenerated): brackets balanced, imports used, no unimported stdlib package referenced (heuristic, **not a compiler**) | Passed |
| All 10 migrations have one Up/Down and balanced markers | Passed |
| Compose file (new `worker` service) parses as YAML; `make -n` renders the new targets | Passed |
| The patch applies cleanly (`patch --dry-run`) to the reconstructed base and reproduces the modified files byte for byte | Passed (see the packaging output) |

## Written but NOT executed
Everything else: the Go build and `gofmt`; all unit tests (events, runner, outbox publisher, planner, worker config); all integration tests (outbox in PostgreSQL, Kafka adapter, whole pipeline); migration 10 and every new SQL statement; the worker binary; the Dockerfile and compose changes.

**The franz-go API was written from memory** (v1.2x): `kgo.NewClient` with `SeedBrokers`, `ClientID`, `RequiredAcks(AllISRAcks())`, `RecordDeliveryTimeout`, `ConsumerGroup`, `ConsumeTopics`, `DisableAutoCommit`, `ConsumeResetOffset(NewOffset().AtStart())`; `ProduceSync`, `PollFetches` with `IsClientClosed`, `EachRecord`, `Errors`; `CommitRecords`; `kadm.NewClient(...).CreateTopics`; `kerr.Error{Retriable}` and `kerr.TopicAlreadyExists`. A mismatch shows up as a compile error in `internal/platform/kafka/kafka.go` only (everything else talks to small interfaces).

Assumptions to confirm by running the Kafka tests: a 3 MiB record is rejected with a **non-retriable** `kerr` error that the adapter classifies as permanent (`TestOversizedRecordIsClassifiedPermanent`); `ProduceSync` returns results in completion order (the adapter maps them back by record pointer); `CreateTopics` returns a map keyed by topic; a consumer group with no offsets starts at the beginning.

Most likely first-run problems: compile errors in the Kafka adapter, SQL typing in the new queries (`$4::text::jsonb`, `ANY($1::text[]::uuid[])`, the `FILTER` aggregates in `OutboxStats`), consumer-group timing in the Kafka tests (joins and rebalances take seconds), and `gofmt` whitespace (`make fmt`).

## Verification procedure
```
# copy new/ into the repository, then apply the patch (see above)
make deps               # adds github.com/twmb/franz-go (and its kadm/kerr packages); commit go.mod and go.sum
make fmt
make up-streaming       # Postgres, Redis, object store, Kafka, Kafka UI
make migrate-up         # expect 10 migrations
make migrate-down && make migrate-up      # migration 10 rolls back and re-applies
make test               # unit tests: events/runner, publisher, planner, worker config
make test-integration   # PostgreSQL outbox tests (Redis and Postgres must be up)
make test-kafka         # Kafka adapter + whole-pipeline tests; stop any running worker first
make lint
```
Most valuable tests: `TestMessagesFlowThroughOutboxKafkaAndPlanner`, `TestSendWritesAMessageCreatedEventInTheSameTransaction`, `TestOutboxInsertIsAtomicWithTheCallersTransaction`, `TestProcessOnceDeduplicatesAndRollsBackFailures`, `TestOnlyOneLeaderAtATime`, `TestRunnerAgainstRealKafkaHandlesDuplicatesAndPoisonEvents`, and the runner and publisher unit tests. Send me the output of any failure.

## Manual drill for the exit criteria ("worker or broker failure loses nothing; duplicates are harmless")
Run `make up-workers` and the API (`make up-apps` or `make run`), then use the debug page to create two users and a conversation and send messages:
1. **Normal flow:** open Kafka UI (http://127.0.0.1:8081). Each message appears on `chat.message.created.v1`. If the recipient has no WebSocket open, a `chat.notification.requested.v1` event appears for them; if they are connected, none does. The worker log shows `outbox backlog` lines with `pending` near 0.
2. **Worker down:** `docker compose stop worker`; send 10 messages (they still work). In psql: `SELECT count(*) FROM outbox_events WHERE published_at IS NULL;` shows the backlog. `docker compose start worker`: the backlog drains and the events appear in Kafka UI.
3. **Kafka down:** `docker compose stop kafka`; sending still works; the worker logs publish failures with growing backoff and the backlog grows. `docker compose start kafka`: it drains (allow up to about 10 s of backoff).
4. **Two workers:** run `make run-worker` on the host while the compose worker runs. Exactly one logs `outbox publisher is now the leader`. Stop the leader; the other takes over within a few seconds.
5. **Poison record:** in Kafka UI produce the text `garbage` to `chat.message.created.v1`. It appears on `chat.message.created.v1.dlq` with a `dlq_error` header, and the consumer carries on.

## Requirements status (revised roadmap, Phase 4B)
| Requirement | Status |
|---|---|
| Transactional outbox written in the message/edit/delete transactions | Written |
| Publisher with leader election, ack-before-mark, parking of unpublishable rows, retention | Written |
| Kafka topics, schemas, keys, versioning rules (event catalog) | Written |
| Idempotent consumers, retries with backoff, dead-letter queue, offset management | Written |
| A real consumer exercising it (planner emitting `notification.requested`) | Written |
| Worker binary with roles, health endpoints, graceful shutdown | Written |
| Exit: "worker/broker failure loses nothing; duplicates harmless" | **Unverified** until you run the tests and the drill |

## Changes to earlier phases (please review)
1. `postgres/messages.go`: three small insertions that write outbox rows inside the existing transactions (Send for non-duplicates, Edit, Delete for non-no-ops). No other behavior changes.
2. `backend/Dockerfile` also builds `/app/worker`; the compose file gains a `worker` service (profile `workers`); the Makefile gains `up-workers`, `run-worker`, `kafka-topics`, `test-kafka`; `.env.example` lists the optional worker variables (commented out).
3. Docs: event catalog (new content), ADR-012, plus 4B sections in deployment, testing, security, failure scenarios and database design; README and roadmap statuses show Phases 1 to 4A as verified. Two small doc changes are manual (see `APPLY.md`): the ADR-003 status line and appending the observability section.

## Decisions to confirm (ADR-012)
1. **Only `message.created` and `message.updated` are produced now.** Membership, receipt and presence events are added with their first consumer.
2. **One active publisher** (advisory lock), which keeps order but caps relay throughput at one process (far above the assumed load).
3. **Poison events are dead-lettered after 5 attempts**, so a long database outage can dead-letter events that then need replay; there is no replay tool yet.
4. **The planner over-notifies when Redis is down** instead of failing.
5. **A new consumer group replays 7 days of history**; consumers must be idempotent.
6. franz-go is the Kafka client (verified as maintained; version pinned by `make deps`).

## Known limitations
- No Kafka authentication, TLS or ACLs (development plaintext).
- Dead outbox rows and dead letters are not alerted on and cannot be replayed with a tool; only logs and Kafka UI show them.
- Per-conversation Kafka order is usually but not always preserved; consumers must use `seq`.
- `notification.requested` has no consumer until Phase 5.
- CI does not run the Kafka tests (no broker service); they skip there.
- No metrics endpoint: backlog and consumer stats are log lines.
- Leader failover time after a network partition is unmeasured; the worker binary has no automated test.
- No end-to-end test with a real broker outage; the manual drill above covers it.
