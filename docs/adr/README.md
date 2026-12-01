# Architecture decision records

Short records of the decisions that shape the system: the context, the choice, and what it costs. The full design is in [`PLAN.md`](../../PLAN.md); its changelog records what changed while building.

| # | Decision | Status |
|---|---|---|
| [001](001-transactional-outbox.md) | Publish to Kafka through a transactional outbox | Accepted |
| [002](002-lesson-id-keying.md) | Key `lesson.requested` by lesson id | Accepted |
| [003](003-provider-failover.md) | Gemini → Groq failover with a circuit breaker per provider | Accepted |
| [004](004-shared-courses.md) | One shared course per normalised topic, with per-user enrollments | Accepted |

Written on 2026-12-01, after Milestone 6. The decisions themselves date from the plan (2026-11-29) and were made as recorded; these records were due with them and are late.
