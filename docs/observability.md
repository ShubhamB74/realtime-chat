# Observability

Status: Not started. First populated in Phase 8.

OpenTelemetry, Prometheus, Grafana, structured logs without sensitive content. Add metrics early: acceptance latency, fast-path delivery latency, sync duration, cursor flush rate, outbox lag, per-conversation lock wait.

## Signals available today (Phase 4B)
Structured logs, no metrics endpoint yet.
- **Outbox backlog** (the main health signal of the reliable path): the worker logs `outbox backlog` every 30 s with `pending`, `oldest_age_seconds` and `dead`. Growing `pending` or `oldest_age_seconds` means the publisher or Kafka is unhealthy; `dead > 0` means Kafka rejected rows permanently.
- **Consumer stats**: `consumer stats` every 30 s (`processed`, `duplicates`, `retried`, `dead_lettered`, `ignored`). Any growth in `dead_lettered` needs investigation.
- **Gateway stats** (Phase 4A): `remote_published_total`, `remote_received_total`, `remote_failed_total`, `remote_dropped_total`.
- Leadership changes are logged (`outbox publisher is now the leader`, `stepped down`).

**Phase 8 should turn these into metrics:** outbox pending and oldest age, dead rows, publish latency (row created to acknowledged), consumer lag per group and partition, dead letters per topic, retry counts, redelivery/duplicate rate.

