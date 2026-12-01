# ADR 002: Key `lesson.requested` by lesson id

**Status:** Accepted (built in M2 part A) · **Date:** 2026-12-01

## Context

After the outline, one course becomes 9–30 lesson tasks. Kafka processes the records of one partition in order, and one partition is consumed by one worker at a time. The natural key, `course_id` (used for `course.requested`, `course.outlined` and `lesson.completed`), would put every lesson of a course on one partition, so a course would generate one lesson after another on one worker however many workers run.

## Decision

`lesson.requested` (12 partitions) is keyed by **lesson id**, so one course's lessons spread across partitions and workers and generate in parallel. Results come back on `lesson.completed`, keyed by **course id**, so the API applies a course's progress in order and SSE events for one course arrive in order.

## Consequences

- Lesson tasks have no order within a course. Nothing needs one: each result is applied by a conditional update on its own lesson row, and the job finishes when its counts say so.
- The lesson id is the identity of a task everywhere: the API's conditional update, the sweeper's re-enqueue, DLQ replay, and the worker's planned `lesson:{id}:lock`. A redelivered task changes nothing once the lesson has a result.
- Parallelism per course is bounded by the partition count and consumer concurrency, not by the key.
- **It cannot balance a burst.** Hashing spreads lessons evenly on average, but in the load test (50 courses at once) the last courses waited on one partition's backlog while others were idle: drain time is set by the busiest partition, not total throughput (PLAN.md changelog, 2026-12-01).
