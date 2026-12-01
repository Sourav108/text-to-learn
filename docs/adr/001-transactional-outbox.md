# ADR 001: Publish to Kafka through a transactional outbox

**Status:** Accepted (built in M2 part A) · **Date:** 2026-12-01

## Context

`POST /courses` must create a job (and a course or an enrollment) in Postgres **and** start generation by publishing `course.requested` to Kafka. Writing to both directly is a dual write: if the commit succeeds and the publish fails, or the reverse, a job either never starts or a worker generates for a job that does not exist. The same holds for every later step the API starts: the `lesson.requested` fan-out after an outline, sweeper re-enqueues, DLQ replays.

## Decision

The API never publishes from a request or a consumer directly. It inserts an `outbox` row (topic, key, payload, headers) in the **same transaction** as the state change. A relay (`OutboxRelay`, polling every 200 ms when idle) locks a batch with `SELECT ... FOR UPDATE SKIP LOCKED`, publishes it with an idempotent producer (`acks=all`), waits for the acknowledgements and marks those rows published, in one transaction. Rows the broker did not acknowledge stay unpublished and go out on a later run. Publishing `course.requested` also moves its job QUEUED → OUTLINING in that transaction.

No Debezium or CDC: it does not fit the single-VM memory budget, and a polling relay is enough at this volume.

## Consequences

- A committed state change always leads to its event; a rolled-back one never does.
- Delivery is **at least once**: if the relay's transaction fails after the broker acknowledged, the row is sent again. Every consumer must be idempotent, which is why every state change in the API is a conditional update and the worker keys work by lesson id.
- Several API replicas can run the relay at once; row locks keep their batches disjoint.
- Up to one poll interval of added latency per hop, and the outbox table needs cleanup (published rows are deleted after 7 days).
- QUEUED means "not yet handed to Kafka", and the stuck-job clock starts at relay publish, not at worker pickup (PLAN.md, Known Limitations).
