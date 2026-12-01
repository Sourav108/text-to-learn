# Text-to-Learn: Backend-First AI Course Generator

**Owner:** Sourav Saha
**Goal:** A portfolio project that shows senior backend skills (distributed async processing, reliability, LLM integration) rather than a frontend-heavy MERN demo.

## Problem

A user enters a topic and gets a structured course: 3–6 modules, 3–5 lessons each, with objectives, rich content blocks, MCQs and video suggestions. LLM calls are slow, flaky and expensive, so the real engineering problem is generating, validating, storing and serving this content reliably at scale.

## What Makes It Mine

- Backend in Spring Boot (Java 21), with Go for the worker service, instead of Node/Express.
- Async, event-driven generation: the API returns a job ID at once, a transactional outbox publishes to Kafka, Kafka fans out one task per lesson, Go workers in a consumer group generate in parallel, and the client tracks progress over SSE.
- Reliability: transactional outbox, an API-owned job state machine, idempotency keys, idempotent consumers, retries with exponential backoff and jitter, dead-letter topics with replay, a stuck-lesson sweeper, a circuit breaker per LLM provider, and **real cross-provider failover (Gemini → Groq)** behind a provider adapter interface.
- Strict output validation: LLM JSON is checked against shared JSON Schemas plus semantic rules, repaired or regenerated when invalid, and syntax and semantic failure rates are tracked separately.
- Cost and latency control: generated courses are **deduplicated across users** by a hash of the normalised topic, with per-user enrollments pointing at the shared course. A per-user token bucket plus a daily quota limit usage, a global per-provider limiter protects free-tier quotas, and tokens plus equivalent cost are tracked per course.
- Benchmarks that measure the system, not the vendor: a **config-switchable fake LLM provider** with tunable latency and failure rates drives all performance numbers.
- Observability: Prometheus metrics, Grafana dashboards and OpenTelemetry tracing across API, Kafka and workers.

## Architecture

- **API service (Spring Boot 4.2, Java 21):** REST endpoints, JWT auth via Auth0, rate limiting, job creation, transactional outbox relay, **sole writer of all state in Postgres**, Kafka consumer for results, SSE fan-out.
- **Kafka (KRaft mode, single broker):** `course.requested`, `course.outlined`, `lesson.requested`, `lesson.completed`, plus DLQ topics. It uses real consumer groups, partition assignment and rebalancing. See [Kafka Topics](#kafka-topics).
- **Worker service (Go):** a consumer group that consumes outline and lesson tasks, calls the LLM through a provider adapter (Gemini, Groq, fake), validates and repairs output, and publishes results. **Never writes to Postgres.** YouTube lookups happen in the API, which owns the `video_cache` table.
- **PostgreSQL:** users, courses (shared), enrollments, modules, lessons (JSONB content), lesson revisions, jobs, outbox, LLM call log, video cache. Postgres is the source of truth and the dedupe store.
- **Redis:** rate limits (per user and per provider), worker locks, cancel flags, SSE pub/sub fan-out across API replicas, hot read cache for course JSON.
- **contracts/:** JSON Schemas for LLM output and Kafka events, shared by Java, Go and the web app and validated in CI.
- **Frontend:** a thin React app for prompt input, a progress view and the lesson renderer. Kept minimal on purpose.
- **Deployment:** Docker (multi-arch, arm64), Kubernetes (k3s on OCI Always Free), Cloudflare Tunnel for public HTTPS, GitHub Actions CI/CD, Terraform for infrastructure.

### LLM providers

| Adapter | Role | Notes |
|---|---|---|
| `gemini` | Primary | Google AI Studio key from a GCP project with **no billing account**. Uses structured output (`responseMimeType: application/json` + `responseSchema`). **Model is configurable (`GEMINI_MODEL`), defaulting to Flash-Lite** (`gemini-flash-lite-latest`, Google's moving alias), the only free-tier Gemini tier with room for real use; see [Free-tier budget](#free-tier-budget). Each call records the `modelVersion` that answered, so the alias never hides which model produced a result. |
| `groq` | Failover | Free tier, OpenAI-compatible API. Configured with an **ordered model list** (`openai/gpt-oss-120b`, `qwen/qwen3.8-27b`, `openai/gpt-oss-20b`; Qwen is a Groq *preview* model, which Groq says not to use in production, so it is never first). Groq's limits are per model, so a 429 sets that model aside (until its retry-after, or its daily window) and the same call moves to the next model; Groq as a whole reports quota exhaustion only when every model is out. All three support **strict** structured output (constrained decoding), which is what the derived schema targets; the validator runs regardless. A second provider survives a Gemini outage, which a second Gemini model would not. |
| `fake` | Tests and all benchmarks | Selected by config. Tunable latency (fixed, normal, or replay of recorded samples), failure rate, 429 rate, invalid-JSON rate and semantic-error rate. Deterministic with a seed. |

The worker has **one circuit breaker per provider** (`internal/llm/breaker`: written for this, because a quota must hold a breaker open until a given time, which `sony/gobreaker`'s fixed open timeout cannot do). When Gemini's breaker is open, traffic goes to Groq. Exhausting a daily quota opens that provider's breaker until the quota resets, and the call that hit it moves on at once. A retry tries a provider that has not failed since its last success first, so a lone task fails over before the breaker opens. When every breaker is open, a call waits within its task's deadline. The adapter interface is small (`GenerateOutline`, `GenerateLesson`, `Repair`), so a third provider is one new adapter plus config.

### Free-tier budget

> **Limits: verify on the AI Studio rate limit page.** Google no longer publishes a fixed free-tier table, and recent reports disagree. The figures below are planning assumptions taken from recent reports (2026-11), not guarantees. Limits apply per GCP project, and daily quotas reset at midnight Pacific time (verify that too).

| Gemini model (free tier) | RPM | Requests/day | Use |
|---|---|---|---|
| Flash-Lite | ~15 | ~500 | **Default primary** |
| Flash | ~5 | ~20 | Not viable: one typical course uses 80% of a day |
| Pro | – | – (not usable on the free tier) | None |

Groq stays the failover. When Gemini's daily quota runs out, its breaker opens and Groq carries the rest of the day. Its limits were **verified in the Groq console on 2026-11-29** and apply **per model**:

| Groq model (free tier) | RPM | Requests/day | Tokens/min | Tokens/day |
|---|---|---|---|---|
| `gpt-oss-120b` | 30 | 1,000 | 8,000 | 200,000 |
| `gpt-oss-20b` | 30 | 1,000 | 8,000 | 200,000 |
| `qwen3.8-27b` | 30 | 1,000 | 8,000 | 200,000 |

**On Groq the token limits bind, not the request limits.** That changes the limiter design: Groq's buckets count tokens (TPM and TPD) as well as requests, keyed by model.

**Calls per course.** A course is 1 outline call plus 1 call per lesson. The shape is 3–6 modules × 3–5 lessons, so 9–30 lessons and **10–31 calls**; a typical course (3 modules × 5 lessons, as the fake provider produces) is **16 calls**. From Milestone 3, a task is up to `MAX_ATTEMPTS` (3) attempts of one call plus at most one repair, so **at most 6 calls per task**, and the sweeper can deliver a lesson up to 3 times (18 calls in the very worst case). Assume about 10% overhead (typical ≈ 18 calls per course); the worst case of a 31-task course is 186 calls, which only a provider failing every call reaches, and the rate limiter and circuit breaker (later in M3) are what stop that from burning a day's quota.

**Generation-time estimate (Flash-Lite, ~15 RPM).** The per-minute limit, not model latency, sets the pace: one call per 4 s at best.
- Typical course (16 calls): **at least ~65 s**, so roughly 1–1.5 min including outline latency. Largest course (31 calls): **at least ~2 min**.
- The limiter is global per provider, so concurrent generations share the budget: two typical courses at once take ~2–2.5 min each. Parallel lesson generation helps only up to the RPM ceiling; on the real provider it cannot beat ~4 s per lesson.
- With Flash (~5 RPM), the same course would take at least ~3.2 min.
- **From Milestone 4** the worker's Redis rate limiter paces every call (one slot per `60 s / (RPM − 1)` per provider and model), so a real provider runs `CONSUMER_CONCURRENCY=4` by default and a typical course still takes ~65 s at 15 RPM. Without `REDIS_ADDR` (no limiter) the old rule applies: one record at a time, enforced at startup. Benchmarks are unaffected because they use the fake provider (12 partitions at once, unpaced unless `FAKE_RPM` is set).

**Tokens per call (assumption until `llm_calls` has real data).** Input is about 1.5–2k tokens: the prompt plus the derived lesson schema (3.7–5.7 KB). Output is about 1.5–2.5k tokens for a full lesson (several KB of JSON: blocks plus 3–5 MCQs). The `gpt-oss` models also spend reasoning tokens, which count toward TPM. Planning figures: **~4,000 tokens per lesson call, ~2,000 per outline**, so a typical 16-call course is **~62,000 tokens** (a 31-call course ~122,000). Replace these with medians from `llm_calls` once real calls are logged (M4).

**Daily capacity (Flash-Lite, ~500 requests/day).** About **31 typical courses a day** (≈ 28 with repair overhead), or 16 of the largest. The per-user limit of 5 new generations a day means **about 6 active users can use up the whole Gemini day**; after that Groq carries the load (or, if Groq's quota also runs out, every breaker is open and requests fail as terminal). Dedupe is what stretches this: joins cost no calls.

**Failover estimates (Groq, per-model limits above, ~4k tokens per lesson call).**
- **Per model:** 8,000 TPM allows about **2 lesson calls a minute**, far below the 30 RPM. A typical course takes **~8 min** on one model. 200,000 TPD is about 50 lesson calls, so **~3 typical courses a day per model**. The 1,000 RPD never binds.
- **All three models, rotated** (independent quotas): ~6 lesson calls a minute, so **~2.5–3 min per typical course**, and ~600,000 tokens a day, so **~9–10 typical courses a day** (about 5 of the largest).
- **Combined daily ceiling:** about 31 (Gemini Flash-Lite) + 9–10 (Groq) ≈ **40 typical courses a day**. With the 5-per-user limit, about 8 active users can use up both providers.
- **Failover latency:** a course that fails over mid-generation slows from ≥ ~4 s per lesson (Gemini, RPM-bound) to ~10 s per lesson with all three Groq models (~30 s on one model). The M3 failover metric should report this.
- **Ways to stretch Groq:**
  - Set `max_completion_tokens` (about 3,000 per lesson) so a limiter reservation is bounded and reconciled with actual usage afterwards.
  - Use low reasoning effort on `gpt-oss` where Groq supports it (verify).
  - Use Groq for lessons only while Gemini's outline quota lasts.

**Demo-seeding estimate.** Seed the demo topics ahead of time so visitors mostly hit dedupe:
- 20 seed topics × ~16–18 calls ≈ 320–360 requests: **~22–25 min** at 15 RPM, using **64–72% of one day's quota**.
- That leaves ~140–180 requests (about 8–10 live courses) for the rest of that day. Seed at most ~20 topics per day, and finish the day before a demo so the quota has reset.
- Seeding uses the normal `POST /courses` path with `LLM_PROVIDER=gemini`. Seeded topics are shared by everyone through dedupe, so seeding is a one-off cost per `prompt_version`. Bumping `prompt_version` means re-seeding.

### Provider schema derivation

Providers accept only part of JSON Schema in structured-output mode. For example, `oneOf`, `const`, `if/then` and string-length limits may be rejected, and OpenAI-style strict mode needs every property listed in `required`. The contracts cannot be sent as-is, and per-provider copies must not be maintained by hand.

- **One source.** `contracts/llm/*.schema.json` stays the only hand-written LLM schema. There are no per-provider schema files in the repo except generated test snapshots (see below).
- **Derived at worker startup.** Each adapter declares a **capability profile**: the keywords it accepts, whether it needs strict mode, and whether it supports unions. A pure function `Derive(contractSchema, profile)` turns the contract schema into what that provider accepts:
  - keep the keywords the provider supports;
  - rewrite known equivalents: `const` → one-value `enum`; `oneOf` → `anyOf` where unions are supported; otherwise flatten a discriminated union into one object with a `type` enum and every branch field optional (or nullable in strict mode);
  - in strict mode, list every property in `required` and make optional ones nullable;
  - drop everything else.
- **Every dropped or loosened constraint is logged** once at startup per adapter, so the gap between what the provider enforces and what the contract demands is visible.
- **Where the worker gets the schemas:** it loads them from `CONTRACTS_DIR` at startup and fails fast if they are missing or don't compile.
  - The worker image is built with the **repo root as Docker build context** and `COPY contracts/ /contracts/`.
  - Tests read `../../contracts` directly.
  - The API puts `contracts/` on its classpath through Gradle `processResources`.
  - Nothing copies schema files by hand.
- **Snapshot tests.** The derived schema for each adapter is committed as a golden file (`worker/internal/llm/<provider>/testdata/derived.<name>.schema.json`), regenerated with `go test -update`, and CI fails if it drifts. Reviewers then see exactly what each provider is sent when a contract changes.
- **The full contract validates every response, from every provider, regardless of what was sent**, followed by the semantic checks. The derived schema only raises first-try validity; it is never trusted as validation.
- **Acceptance smoke test:** a manual workflow (`workflow_dispatch`, uses real keys, one call per provider per schema) confirms each provider accepts its derived schema. It is not part of PR CI, so it costs no quota there.

## Core APIs

- `POST /courses` returns `202 { jobId, courseId, deduplicated }` with `Location: /jobs/{jobId}`.
  - **`Idempotency-Key` is required**: 1–255 visible ASCII characters, scoped per user, kept for 24 hours. Missing or malformed returns `400`.
  - A replay with the same key and the exact same body returns the stored response. The same key with a different body returns `422`. After 24 hours the key can be reused.
  - If a course with the same topic hash exists (ready or still generating), the user is enrolled in it and no new generation starts (`deduplicated: true`, `jobId` = that course's latest job).
  - A FAILED course is retried instead (see [State Machines](#state-machines)).
  - The response is `202` in every case (Milestone 1's synchronous mode also returned `202`, which kept the contract stable when M2 made generation async). Clients read the outcome from the job, never from the POST status.
- `GET /jobs/{id}` returns job status as JSON. It is visible to the user who requested the job **and to every user enrolled in its course**, because deduplicated users are handed someone else's job ID. This is the polling fallback and is used by tests.
- `GET /jobs/{id}/events` streams progress over SSE: a snapshot on connect, then deltas. Same visibility as `GET /jobs/{id}`. See [SSE](#sse).
- `POST /jobs/{id}/cancel` cancels a non-terminal job.
- `GET /courses` lists the caller's enrolled courses, newest enrollment first (at most 200): id, `currentJobId`, topic, title, status and lesson counts. **Built in M6 part A**: listed here since the first plan, but M1–M4 shipped without it.
- `GET /courses/{id}` (enrolled users only; others get `404`) returns the course **structure**: modules, lesson summaries (id, position, title, status) and `currentJobId`, the job this user should follow. It does **not** include lesson content: a full course could be about 600 KB.
- `GET /lessons/{id}` (enrolled users only) serves one lesson's content.
- `GET /jobs/{id}/calls` (M6 part A; same visibility as `GET /jobs/{id}`) returns the job's rows in `llm_calls` in recorded order (`eventId`, `seq`, `lessonId`, purpose, provider, model, outcome, latency, tokens; no cost) and `servedBy`, the provider and model that served each SUCCEEDED lesson. The UI's engineering panel derives retries, repairs, failovers and redeliveries from it. Calls arrive with a task's result, so a retry is visible only once its lesson has finished.
- Errors are RFC 9457 problem details (`application/problem+json`).
- `POST /lessons/{id}/regenerate` (header `Idempotency-Key`) is async and returns `202 { jobId }`.
- `GET /lessons/{id}/pdf` exports the lesson as a PDF, generated on the server.
- `POST /admin/dlq/replay?jobId=&topic=&dryRun=` re-drives DLQ records (admin only: the Auth0 RBAC permission `admin:dlq`). `dryRun` defaults to `true`. Each record is replayed at most once, through the outbox, and only if it still fits the current state (see [DLQ](#dlq)).

## State Machines

```
Job:    QUEUED ─▶ OUTLINING ─▶ GENERATING ─▶ COMPLETED (every lesson SUCCEEDED)
           │           │            ├───────▶ PARTIAL   (≥1 lesson FAILED, ≥1 SUCCEEDED)
           │           │            └───────▶ FAILED    (every lesson FAILED)
           │           └──────────▶ FAILED   (outline failed after retries)
           └──────────────────────▶ CANCELLED (user cancel, any non-terminal state)

Lesson: PENDING ─▶ QUEUED ─▶ SUCCEEDED
                      ├────▶ FAILED ─(regenerate)─▶ QUEUED
                      └────▶ QUEUED (sweeper re-enqueue after timeout)
SUCCEEDED ─(regenerate)─▶ QUEUED   (old content kept in lesson_revisions)
```

- **The API is the only writer of state.** Workers read Kafka, call the LLM and publish results.
- Every transition is a **conditional UPDATE** (`... WHERE id = ? AND status = 'QUEUED'`). If 0 rows change, the event was a duplicate and is ignored. Job counters (`done_lessons` = SUCCEEDED, `failed_lessons` = FAILED) are incremented in the same transaction, only when a row changed.
- **Lesson results:** `lesson.completed` moves the lesson QUEUED → SUCCEEDED/FAILED only if it belongs to the event's course and is still at the event's `revision`. The job counter update (`... AND status = 'GENERATING' RETURNING` the counters) serialises concurrent results on the job row, so exactly one transaction sees `done + failed = total` and finishes the job (conditional on GENERATING) and the course (READY, PARTIAL or FAILED). A `contentSchemaVersion` the API does not support is dead-lettered, like an unknown envelope version.
- **Course status:** GENERATING → READY | PARTIAL | FAILED. A PARTIAL course is kept and deduplicated against like a READY one; its failed lessons wait for regeneration. A course whose lessons **all** failed is FAILED, not PARTIAL, so the retry rule below applies. **A FAILED course is not a dead end.** The unique dedupe key would otherwise send every later request for that topic to the failed course forever. The next `POST /courses` for the topic, under the course row lock (`SELECT ... FOR UPDATE`), resets it to GENERATING, creates a new COURSE job and **repoints every existing enrollment's `via_job_id` at the new job**, so no enrollee keeps following the superseded job (`currentJobId` in `GET /courses/{id}` moves with it). Deduplicated flags are not changed. Idempotency replays still return the response originally stored for that key.
- **Outline step:** `course.requested` → worker generates the outline → `course.outlined` → the API inserts modules and lessons and fans out `lesson.requested` through the outbox, all in one transaction.
- **Sweeper** (API, every 60s): a lesson of a GENERATING job that has been `QUEUED` for 10 minutes since it was last enqueued (`queued_at`) is re-enqueued with `attempts + 1` (a new `lesson.requested` through the outbox), until `lessons.attempts` reaches `ttl.sweeper.max-attempts` (3); then it is marked `FAILED` (`TIMED_OUT`) and counted like a worker's FAILED result, so the job finishes. Lessons have no GENERATING status: the API never learns that a worker started one, so QUEUED means waiting **or** in progress. Jobs are not finalised by the sweeper: the stuck-job guard (`ttl.jobs.max-age`, 1h without progress, applied on read) covers jobs stuck before their lessons exist.
- **Cancel:** sets `CANCELLED` and the Redis key `job:{id}:cancelled`. Workers skip tasks for cancelled jobs. A job with other users enrolled waiting on it is not cancelled: only that user's enrollment is removed.
- **Regenerating a shared course:** creates a new revision of the shared lesson that all enrollees see. History is kept in `lesson_revisions`. Per-user forks are out of scope.

## Reliability Design

### Idempotency
- **HTTP: a dedicated `idempotency_keys` table**, primary key `(user_id, idempotency_key)`, storing a SHA-256 of the request body and the response (`job_id`, `course_id`, `deduplicated`).
  - It cannot live on `jobs`: a deduplicated request creates no job, so there would be nowhere to store its key, and reusing that key with a different body could not be detected.
  - The key is recorded **in the same transaction** that decides the outcome. A concurrent request with the same key blocks on the primary key, finds a live row, rolls back, and replays the winner's response.
  - **Expiry: 24 hours** (`ttl.idempotency.ttl`). Lookups ignore older rows, so expiry is exact. Claiming a key upserts over an expired row (`ON CONFLICT ... DO UPDATE ... WHERE expired`).
  - A `@Scheduled` cleanup deletes expired rows hourly, in batches of 1,000 and at most 100 batches per run. It is safe on several API replicas at once and uses an index on `created_at`.
- **Job creation uses a transactional outbox:** the job, course or enrollment, and outbox rows are written in one transaction. A polling relay (`@Scheduled`, `SELECT ... FOR UPDATE SKIP LOCKED`, publish, set `published_at`) sends them to Kafka. Idempotent producers on both Java and Go. No Debezium (does not fit the memory budget).
- **Course dedupe is enforced by a unique constraint** on `(topic_hash, prompt_version)`. `INSERT ... ON CONFLICT DO NOTHING` decides atomically whether a request starts a generation or joins an existing one. This also covers concurrent identical requests, with no separate in-flight lock.
- **Consumers:** delivery is at-least-once. The API dedupes via conditional updates. Workers take `SET lesson:{id}:lock NX EX 300` in Redis before calling the LLM, so a redelivered message does not trigger a second call while the first is still running.

### Retries, backpressure, validation
- Errors are either **retryable** (timeout, 5xx, 429, invalid JSON) or **terminal** (400, safety block, unknown event `schemaVersion`). Invalid output after repair is retryable (M3 part A). Every breaker open is not terminal: the call waits for the first one to reopen, and fails at once only if none reopens before the task's deadline (M3 part B).
- Workers take a slot from a **global per-provider rate limiter in Redis** before each call (M4: `internal/ratelimit`), keyed by provider **and model**, and honour `Retry-After`. It paces **requests per minute** only: `GEMINI_RPM` (15) and `GROQ_RPM` (30 per model). Daily request quotas are left to the breaker (a `PerDay` 429 holds it open until the reset), and Groq's token limits to its 429s and per-model rotation; see [Known Limitations](#known-limitations) for why the planned token reservation was not built. It fails open when Redis is unavailable. The per-user bucket at the API handles fairness; the global limiter protects quotas.
- In-process retry: at most 3 attempts (`MAX_ATTEMPTS`) with 2s/4s/8s backoff and full jitter, then failover to the next provider, then DLQ. Invalid output (still invalid after its repair) is **retryable**: it fails that attempt, not the task.
- **Validation pipeline, per attempt** (so at most 2 LLM calls per attempt, 6 per task):
  1. Structured output mode.
  2. Full contract schema (from `contracts/llm/`), then semantic checks the schema cannot express: no duplicate options within an MCQ, no duplicate lesson titles within a course, lesson `title` matching the requested title, and code blocks that are not empty after trimming. Counts and bounds (3–6 modules, 3–5 lessons per module, exactly 4 MCQ options, `answerIndex` 0–3) are enforced by the schema itself.
  3. Local cleanup (e.g. strip code fences).
  4. One repair call that sends the validator errors back to the model, together with the original request (truncated output does not say what was asked).
  5. Still invalid: the attempt fails, and the next attempt is the full regenerate.
  6. Attempts exhausted: FAILED result and DLQ.
- **Offsets:** auto-commit is off. A record is committed only after its result is published, so `kill -9` means redelivery, never loss.
- **Shutdown:** on SIGTERM, finish the in-flight lesson (`terminationGracePeriodSeconds: 90`) and leave the group. The consumer session timeout is about 15s, so partitions are reassigned quickly after a hard kill.

### DLQ
- Topics: one `<topic>.dlq` per consumed topic: `course.requested.dlq` and `lesson.requested.dlq` (written by workers), and `course.outlined.dlq` and `lesson.completed.dlq` (written by the API). All have 30-day retention. Headers: `error_class`, `error_message`, `attempts`, `first_failed_at`, `worker_version`, `provider`, `traceparent`, and on **every** DLQ (worker and API) `source_topic`, `source_partition`, `source_offset`, so replay reads one header set.
- On terminal failure the worker publishes to the DLQ **and** sends `lesson.completed` with `status=FAILED`, so the job can finish as `PARTIAL`. The UI marks failed lessons; it shows "Regenerate" once `POST /lessons/{id}/regenerate` exists (not built: see M3's prerequisites).
- A Grafana panel and alert fire when DLQ depth is above 0. Replay goes through `POST /admin/dlq/replay`.
- **Replay must respect API-owned state**, so it is not a blind re-publish. One transaction per record: any state change, the outbox row, and a `dlq_replays` row (V5, keyed by DLQ topic/partition/offset) so a record is replayed at most once.
  - **Attempt bound:** a replayed record that fails again is dead-lettered at a new offset, so once-per-record alone would let a poisoned record loop DLQ → source → DLQ for as long as someone keeps replaying. `dlq_replays` also stores the envelope `eventId`, which every hop keeps; an event is replayed only while `1 + replays of that eventId` < `ttl.sweeper.max-attempts` (3). `course.requested` also stops at envelope `attempt` 3, and `lesson.requested` once `lessons.attempts` reaches 3 (the requeue is conditional on it, so sweeper and replay share one delivery budget). Refused records are reported as `EXHAUSTED`.
  - `course.outlined`, `lesson.completed`: re-published as they are; conditional updates ignore stale ones.
  - `course.requested`: only while the job is QUEUED or OUTLINING. A FAILED course is retried by the next `POST /courses` instead.
  - `lesson.requested`: only while the lesson is still QUEUED at the record's revision (counts as one more delivery). A lesson already reported FAILED is not reopened: that would be a FAILED → QUEUED transition the state machine gives only to regenerate, and open SSE streams drop a lesson going backwards.

### Event versioning
- Every consumer (worker and API) checks the envelope's `schemaVersion` against the versions it supports, before validating the payload.
- **An unknown `schemaVersion` goes straight to that topic's DLQ with no retry**, is logged at **error** level (topic, partition, offset, `eventId`, `type`, received version, supported versions), and its offset is committed. Retrying cannot help: the consumer's code would have to change first.
- DLQ header `error_class=UNKNOWN_SCHEMA_VERSION`. Unknown-version records are counted in their own metric, so a bad deploy shows up apart from LLM failures.
- What happens to state afterwards:
  - Lesson: if a dead-lettered event leaves a lesson in `QUEUED`, the sweeper handles it as usual (re-enqueue up to `max_attempts`, then `FAILED`).
  - Course: if `course.outlined` is dead-lettered, the job is finalised as `FAILED` by the stuck-job rule.
- Rollout rule: deploy consumers that understand version N+1 before any producer emits it. Producers keep emitting version N until all consumers are upgraded.

### SSE
- **Auth:** the client uses `@microsoft/fetch-event-source`, which can send `Authorization: Bearer`, unlike native `EventSource`. That alone is not enough (M6 part A): the library reuses the headers it was given on every reconnect, so a stream that outlives its token would reconnect with 401 forever. The client passes its own `fetch`, which takes a current token on every (re)connect and a forcibly refreshed one after a 401; a 404 stops reconnecting. The library also treats a clean close as the end, so `onclose` throws unless `job.finished` arrived, which turns a shutdown or timeout close into a reconnect with backoff.
- **Snapshot on connect:** the first event is a `snapshot` built from Postgres (job status, counts, per-lesson status), followed by deltas (`lesson.completed`, `lesson.failed`, `job.status`). Reconnects never depend on replay. If the job is already terminal, the server sends the snapshot and `job.finished`, then closes.
  - The stream **subscribes before it reads the snapshot**, so no change can fall between the two. Events are published only **after the transaction commits**, so a snapshot read after an event already contains it.
  - The stream remembers the status and lesson statuses it has sent and **forwards only events that move them forward**: a delta the snapshot already contained is dropped, so the client never sees a duplicate or goes backwards. A lesson event the stream cannot place makes it send a fresh `snapshot`.
  - `job.status` carries a **full snapshot**, not just the status: the OUTLINING → GENERATING change is when the lessons first exist, and a client connected earlier has no other way to learn them.
  - Lesson deltas carry the job's counters (`totalLessons`, `doneLessons`, `failedLessons`).
  - Event ids are sent but are per-connection counters: `Last-Event-ID` is ignored because the snapshot replaces replay.
  - Each stream runs on its own virtual thread, which also sends the keep-alive. On shutdown, open streams get a **`server.shutdown`** event and are closed **before** the web server's graceful shutdown, so 30-minute streams never hold it up. Only `job.finished` means the job is over; after any other close the client reconnects and gets a snapshot.
- **15-second keep-alive:** a `: ping` comment every 15s keeps the stream alive through Cloudflare's idle timeout. The server also sends `retry: 3000`, `X-Accel-Buffering: no` and `Cache-Control: no-cache`, sets an explicit `SseEmitter` timeout of 30 minutes, and turns on virtual threads.
- **Fan-out:** in Milestone 2 the API runs as one replica and fans events out to its connected clients in process. **From Milestone 5** (M5 part A; k8s runs two replicas): the replica that commits a change delivers the event to its own streams, then runs `PUBLISH job:{id}` on Redis from a thread of its own (never the Kafka listener's). Every replica holds one pattern subscription to `job:*`, ignores its own messages (by a per-process origin id) and forwards the rest to its own streams, in the order each replica published them. Events from two replicas can still interleave, so a stream never lets a lesson delta lower the counters it has sent. Pub/sub is fire-and-forget and Redis is optional, so a message can be lost (Redis down, a replica resubscribing). Two things bound the damage: when the subscription is (re-)established every local stream re-reads its job, and an idle stream re-reads it every `ttl.sse.resync` (60s); either sends a fresh `snapshot` only if something changed. A lost event therefore delays a client by about 75 s at most (one resync period plus one keep-alive) but never leaves it stuck. The API starts and serves with Redis down; it keeps retrying the first subscription in the background. Metrics: `ttl.sse.fanout.published`, `.received`, `.dropped`.

### Health probes
- **API:**
  - Liveness probe: `/actuator/health/liveness` (process only).
  - Readiness probe: `/actuator/health/readiness`: `readinessState` + `db`. **Not Redis** (M4): the API's only Redis use, rate limiting, fails open, so Redis is optional by design; gating readiness on it would take every replica out of rotation during a Redis outage and block all requests. Redis is reported in the `dependencies` group (`/actuator/health/dependencies`) for dashboards.
  - Never use plain `/actuator/health` for liveness: once Postgres is a dependency, a database outage would restart every API pod and make things worse.
- **Worker:**
  - `/healthz`: liveness, process only.
  - `/readyz`: readiness. Returns 200 only once the Kafka client is connected and has joined its consumer group, and the contracts are loaded and compiled.
  - From Milestone 2 workers serve no traffic (only the two probes; M1's `POST /v1/generate` was removed with the sync path), so `/readyz` is what rolling updates wait on, and it shows stuck workers in dashboards. The API no longer depends on the worker in compose.
- k8s also uses a `startupProbe` on the API (60s budget, per the resource budget) so slow JVM starts on 2 OCPU are not killed by liveness.
- In k8s the API's actuator runs on a **separate management port** (8081, `MANAGEMENT_SERVER_PORT`): the probes and `/actuator/prometheus` are there, and the ingress only routes to 8080. `/actuator/prometheus` is open without a token only on that port; on the public port it is denied to everyone.

### Abuse and quota guards
- At most **5 new generations per user per UTC day** (`TTL_DAILY_GENERATIONS`; a new course or a retried FAILED one); joining an existing course never counts. Checked in Postgres (`course_requests`) inside the transaction that decides the request, under a per-user advisory lock. Past it: `429` with `Retry-After` until midnight UTC.
- A per-user **token bucket** in Redis on every `POST /courses` that is not an idempotent replay (burst 5, one more every 6 s). Past it: `429` with `Retry-After`. Fails open without Redis; the daily quota still bounds spend.
- At most **1 active generation per user** (joining an existing course does not count): a request that would start a generation while a job the user *requested* is QUEUED, OUTLINING or GENERATING gets `409` with that job's `jobId` and `courseId`, and nothing is queued. Checked under the same per-user advisory lock as the daily quota, so concurrent requests start one generation. A job past `ttl.jobs.max-age` is failed by the stuck-job guard there and no longer blocks.
- The topic is capped at 200 characters and inserted into the prompt as quoted data. Safety blocks are rejected.

## Data Model

Constraints use `text` + `CHECK`, not Postgres enums. IDs are UUIDv7, generated in the application.

**Topic normalisation:**
1. NFKC.
2. Lowercase.
3. Remove apostrophes ("Newton's" = "Newtons").
4. Turn sentence punctuation (quotes, brackets, `! ? , ; :`) into spaces.
5. Collapse whitespace, trim, and remove trailing dots.

Symbols that change meaning are **kept**: `+ # . - / &`. **Stripping all punctuation would be wrong**: "C++", "C#" and "C" would all become "c", and ".NET" would become "net".

Rules:
- The topic must contain a letter or digit.
- At most 200 characters (code points), checked before and after NFKC.
- `topic_hash = sha256(topic_norm)`.

Normalisation is lexical only: "Intro to Python" and "Python basics" are different courses.

```sql
users        (id uuid PK, auth0_sub text UNIQUE NOT NULL, email text, created_at timestamptz NOT NULL)

courses      (id uuid PK,                                     -- shared across users, no owner
              topic_display text NOT NULL,                    -- first requester's wording
              topic_norm text NOT NULL, topic_hash bytea NOT NULL,
              prompt_version int NOT NULL,
              title text, description text,
              status text CHECK (status IN ('GENERATING','READY','PARTIAL','FAILED')),
              created_by uuid FK users, created_at, updated_at,
              UNIQUE (topic_hash, prompt_version))            -- the dedupe key; also serves lookups,
                                                              -- so no separate (topic_norm, ...) index

enrollments  (user_id uuid FK users, course_id uuid FK courses,
              via_job_id uuid FK jobs,                        -- job to follow; repointed on FAILED retry
              deduplicated boolean NOT NULL,                  -- true = no new generation for this user
              enrolled_at timestamptz NOT NULL,
              PRIMARY KEY (user_id, course_id))
              INDEX (course_id)

modules      (id uuid PK, course_id uuid FK courses ON DELETE CASCADE, position smallint,
              title text, objectives jsonb, video_query text,
              UNIQUE (course_id, position))

lessons      (id uuid PK, module_id uuid FK modules ON DELETE CASCADE, course_id uuid FK courses,
              position smallint, title text,
              status text CHECK (status IN ('PENDING','QUEUED','SUCCEEDED','FAILED')),
              content jsonb NULL, content_schema_version int, revision int NOT NULL DEFAULT 0,
              attempts int NOT NULL DEFAULT 0, last_error text, queued_at timestamptz, updated_at,
              UNIQUE (module_id, position))
              INDEX (course_id, status);  INDEX (status, queued_at) WHERE status = 'QUEUED'

lesson_revisions (lesson_id uuid FK lessons, revision int, content jsonb, created_at,
              PRIMARY KEY (lesson_id, revision))

jobs         (id uuid PK, requested_by uuid FK users, course_id uuid FK courses, lesson_id uuid NULL,
              kind text CHECK (kind IN ('COURSE','LESSON_REGEN')),
              status text CHECK (status IN ('QUEUED','OUTLINING','GENERATING','COMPLETED','PARTIAL','FAILED','CANCELLED')),
              total_lessons int, done_lessons int DEFAULT 0, failed_lessons int DEFAULT 0,
              error text, created_at, started_at, finished_at,
              last_progress_at timestamptz NULL,              -- relay publish, outline or latest lesson result
              CHECK ((kind = 'LESSON_REGEN') = (lesson_id IS NOT NULL)))
              INDEX (course_id, created_at DESC);  INDEX (status) WHERE status IN ('QUEUED','OUTLINING','GENERATING')

idempotency_keys (user_id uuid FK users, idempotency_key text CHECK (length 1..255),
              request_hash bytea,                             -- sha256 of the request body
              job_id uuid FK jobs, course_id uuid FK courses, deduplicated boolean,
              created_at timestamptz,                         -- expires after 24h
              PRIMARY KEY (user_id, idempotency_key))
              INDEX (created_at)                              -- for the cleanup job

outbox       (id bigserial PK, topic text, msg_key text, payload jsonb, headers jsonb,
              created_at timestamptz, published_at timestamptz NULL)
              INDEX (id) WHERE published_at IS NULL

llm_calls    (id bigserial PK, event_id uuid, seq int,        -- UNIQUE (event_id, seq): an event counts once
              job_id uuid FK, course_id uuid FK, lesson_id uuid NULL,
              purpose text,       -- OUTLINE | LESSON | REPAIR
              provider text, model text, prompt_tokens int, completion_tokens int, latency_ms int,
              outcome text,       -- OK | INVALID_* | RATE_LIMITED | ERROR | SAFETY
              est_cost_usd numeric NULL,   -- ESTIMATE from ttl.cost.prices at write time; NULL = unpriced
              created_at)         -- written by the API from course.outlined and lesson.completed usage

course_requests (id bigserial PK, user_id uuid FK, course_id uuid FK, job_id uuid FK,
              outcome text,       -- GENERATED | RETRIED | DEDUPLICATED (idempotent replays are not rows)
              created_at)         -- daily quota and dedupe hit rate

video_cache  (query_norm text PK, results jsonb, fetched_at timestamptz)   -- one YouTube search per module

-- No model_prices table: prices are configuration (ttl.cost.prices: provider, model-prefix,
-- input/output USD per 1M tokens), matched by the longest model prefix.
```

**How `POST /courses` resolves:**
1. Normalise and hash the topic. If a live idempotency row exists for the key, replay it, or return `422` if the body differs.
2. In one transaction, `INSERT INTO courses ... ON CONFLICT (topic_hash, prompt_version) DO NOTHING`.
   - **If inserted:** create the job and the enrollment (`deduplicated=false`), plus an outbox row for `course.requested` from M2.
   - **If the course exists and is FAILED:** lock it, reset it to GENERATING, create a new job, enrol the requester (`deduplicated=false`) and repoint every enrollment at the new job.
   - **Otherwise:** create the enrollment (`deduplicated=true`, `via_job_id` = the course's latest COURSE job) and return that job's id. The user's SSE stream follows the existing generation, or gets a terminal snapshot right away.
3. Claim the idempotency key in the same transaction.
4. Generation runs after commit, via the outbox (M1 ran it synchronously in the request).

**Redis keys:**
- `rl:user:{id}:courses`: per-user token bucket on `POST /courses`.
- `rl:provider:{provider}:{model}`: global per-provider limiter (next free slot, per model).
- `lesson:{id}:lock`: worker lock.
- `job:{id}:cancelled`: cancel flag.
- `course:{id}:json`: hot read cache, 1h TTL.
- Pub/sub channel `job:{id}`: SSE fan-out.

## Kafka Topics

Kafka runs in KRaft mode with a single broker and RF=1. Events are JSON, with schemas in `contracts/events/` and no Schema Registry.

| Topic | Key | Partitions | Producer → Consumer | Retention |
|---|---|---|---|---|
| `course.requested` | course_id | 3 | API (outbox) → worker group | 7d |
| `course.outlined` | course_id | 3 | worker → API group | 7d |
| `lesson.requested` | **lesson_id** (spreads one course's lessons across partitions) | 12 | API (outbox) → worker group | 7d |
| `lesson.completed` | course_id (keeps progress in order per course) | 6 | worker → API group | 7d |
| `course.requested.dlq`, `lesson.requested.dlq` | same as source | 1 | worker → replay endpoint | 30d |
| `course.outlined.dlq`, `lesson.completed.dlq` | same as source | 1 | API → replay endpoint | 30d |

**Naming constraint:** topic names use **dots only, never underscores** (`<entity>.<event>`, plus `.dlq` for dead letters). Kafka maps both `.` and `_` to the same character in metric names, so mixing them can make two topics collide in metrics.

**Topic provisioning:** auto-creation is off (`auto.create.topics.enable=false`). Applications never create topics.
- `deploy/kafka/topics.txt` is the single declaration: one line per topic with name, partitions, `retention.ms` and `cleanup.policy`.
- `deploy/kafka/create-topics.sh` reads it, runs `kafka-topics.sh --create --if-not-exists` for each topic, and raises the partition count on existing topics when the file asks for more. It never lowers partitions. It reports, but does not change, config drift, and it fails on any name containing `_`.
- **Compose:** a one-shot `kafka-init` service runs the script after Kafka is healthy. `api` and `worker` depend on it with `condition: service_completed_successfully`.
- **k3s:** the same script runs as the `kafka-init` Job, from a ConfigMap generated from `topics.txt` by `deploy/kafka/kustomization.yaml`. A Job's template is immutable and a finished Job is not rerun by `kubectl apply`, so `deploy/k8s/deploy.sh` deletes it before every apply. The API and the worker wait for every declared topic in an init container (`wait-for-topics.sh`), the k8s equivalent of compose's `service_completed_successfully`.

**Envelope:**
```json
{
  "eventId": "uuidv7", "type": "lesson.requested", "schemaVersion": 1,
  "occurredAt": "2026-11-29T10:00:00Z", "jobId": "…", "courseId": "…", "attempt": 1,
  "payload": { }
}
```
`traceparent` goes in Kafka headers (W3C/OTel).

**Payloads:**
- `course.requested`: `{ topic, topicNorm, promptVersion, constraints: { modules: { min: 3, max: 6 }, lessonsPerModule: { min: 3, max: 5 } } }`. There is no provider field: choosing the provider and failing over are worker concerns.
- `course.outlined`: `{ status: OK|FAILED, outline?: <contracts/llm/course-outline.schema.json>, usage, error? }`. `outline` is required when `OK` and `error` when `FAILED`. The outline is the validated LLM output, embedded unchanged: `{ title, description, modules: [{ title, objectives[], videoQuery, lessons: [{ title }] }] }`. **Positions are array order** (1-based in Postgres). `videoQuery` is the search phrase for that module's single YouTube lookup. When the API handles this event, it resolves videos: for each module it looks up `video_cache` by the normalised `videoQuery`, and on a miss runs one YouTube search and stores the result. The lookup runs outside the outline transaction, and a failure there never blocks lesson fan-out.
- `lesson.requested`: `{ lessonId, courseTitle, moduleTitle, moduleObjectives[], lessonTitle, siblingLessonTitles[], promptVersion, isRegeneration, revision }`
- `lesson.completed`: `{ lessonId, revision, status: SUCCEEDED|FAILED, content?: <contracts/llm/lesson-content.schema.json>, contentSchemaVersion, usage: { calls: [{ purpose, provider, model, promptTokens, completionTokens, latencyMs, outcome }] }, error?: { class, message } }`

Lesson content (~10–30 KB) stays well under Kafka's default 1 MB message size.

## Repo Layout

```
text-to-learn/
├── contracts/                 # single source of truth, validated in CI
│   ├── events/                #   JSON Schema per Kafka event + envelope
│   ├── llm/                   #   course-outline.schema.json, lesson-content.schema.json
│   └── examples/              #   golden fixtures used by api + worker tests
├── api/                       # Spring Boot 4.2, Java 21, Gradle 9 (wrapper)
│   └── src/main/java/.../{course,enrollment,job,lesson,outbox,sse,ratelimit,auth,youtube,pdf,admin}
│       src/main/resources/db/migration   # Flyway
├── worker/                    # Go
│   ├── cmd/worker/
│   └── internal/{consumer,llm/{gemini,groq,fake,breaker,failover},validate,repair,
│                 ratelimit,breaker,telemetry}
├── web/                       # React + Vite + TS, minimal
├── deploy/
│   ├── compose/               # local dev: postgres, kafka (KRaft), redis, otel; same versions as prod
│   ├── kafka/                 # topics.txt (single topic declaration) + create-topics.sh
│   ├── k8s/base + overlays/{local,oci}   # kustomize; deploy.sh, local/up.sh (k3d), e2e.sh
│   ├── terraform/oci/         # VCN, A1 instance, block volume, budget alert, backup bucket
│   │                          #   + check-guardrails.sh (CI: A1 shape only, no load balancer)
│   └── observability/         # prometheus config + rules, grafana dashboard JSON, their manifests
├── loadtest/k6/ + chaos/      # k6 scripts, kill-worker script
├── docs/adr/                  # 001-transactional-outbox, 002-lesson-id-keying,
│                              # 003-provider-failover, 004-shared-courses
└── .github/workflows/
    ├── ci.yml                 # api, worker, contracts, web, compose, chaos, terraform, k8s (k3d)
    ├── deploy.yml             # M5: amd64 + arm64 images on native runners, pushed to GHCR on main;
    │                          #   the deploy-to-k3s job is M5 part B
    └── provider-smoke.yml     # manual: derived schemas accepted by real providers
```

Go validates schemas with `santhosh-tekuri/jsonschema` and Java with `networknt/json-schema-validator`. The Go Kafka client is **franz-go** (pure Go, no cgo, builds cleanly for arm64).

Both Docker images build with the **repo root as context** (`docker build -f worker/Dockerfile .`), so they can include `contracts/` without copying files by hand. The fixture check runs with Ajv (Node) in the `contracts` CI job.

**Deploy path:** Actions builds native arm64 images, pushes them to public GHCR, then a `deploy` job (main branch only, GitHub Environment with required approval) connects over SSH through the Cloudflare Tunnel and runs `kubectl apply -k`. The k3s API (6443) is never exposed. No Argo CD (~500 MB), and no self-hosted runner on the VM.

## Measurable Outcomes (for resume)

> **All performance benchmarks run against the `fake` LLM provider.** Free-tier Gemini and Groq rate limits (requests per minute) would otherwise cap throughput, and the numbers would measure the vendor's rate limiter rather than this system. The fake provider's latency distribution is set from recorded real-provider samples, with fixed failure, 429 and invalid-JSON rates. Every published number states the fake-provider config it ran under (latency distribution, failure rates, seed).

- **Parallel vs sequential generation time** for an N-lesson course: 1 worker with concurrency 1, compared with 2 workers × 12 partitions. Fake provider.
- **p95 latency** of `POST /courses` and `GET /courses/{id}` under a k6 load test run off-box (laptop or Actions runner, never on the VM). Fake provider.
- **Zero lost jobs:** `kill -9` a worker pod every 30s during a 200-course run with the fake provider at a 5% failure rate. Every job reaches a terminal state within 15 minutes, and lesson counts match. Automated in `chaos/` and run in CI from milestone 3.
- **Dedupe (cache) hit rate and tokens saved per 100 requests**, priced at paid list prices from the `ttl.cost.prices` table (an estimate, not billing data). A "hit" is a `POST /courses` that resolves to an existing course (ready or in-flight) through the topic-hash unique constraint, with no new LLM calls. **The rate depends on the topic mix and on how loose normalisation is**: lexical normalisation only merges near-identical wordings, and in-flight joins count as hits. The load test therefore draws topics from a stated distribution (Zipf over 50 topics, with wording variants) and reports that distribution next to the number.
- **JSON validity** on first try vs after repair, reported **separately for syntax and semantic checks** and per provider. This is measured from real Gemini and Groq calls logged in `llm_calls`, because it is a property of the models, not of throughput. It is the only metric not taken from the fake provider.
- **Failover:** with Gemini forced to fail (fault injection in the adapter), share of lessons completed via Groq, plus the added latency.

## Milestones

0. **Skeleton (done, 2026-11-29, branch `m0-skeleton`):** monorepo, `deploy/compose` (Postgres 16, Kafka 4.3 KRaft, Redis 7), `contracts/` schemas with valid and invalid fixtures, Spring Boot and Go health-only skeletons, a single `ci.yml` (api, worker, contracts, compose jobs).
1. **Thin end to end, sync:** Flyway schema (including courses, enrollments and topic-hash dedupe), `POST /courses`, Auth0 resource server. **The LLM client lives in Go from day one**: the API calls the worker over internal HTTP synchronously. Gemini adapter with structured output, plus the **fake adapter** switched by config. Also in this milestone:
   - **Part A (done, 2026-11-29, PR #2):**
     - Placeholder renames: `io.github.sourav108.texttolearn`, `github.com/Sourav108/text-to-learn/worker`, schema `$id`s under `https://github.com/Sourav108/text-to-learn/blob/main/contracts/`.
     - `preferredProvider` removed from the contract.
     - Flyway V1 and V2.
     - Auth0 resource server, with a local-key `test` profile.
     - `POST /courses` (idempotency with 24h expiry, dedupe, FAILED retry with enrollment repointing), `GET /courses/{id}`, `GET /jobs/{id}`.
     - A `StubCourseGenerator` behind the `CourseGenerator` interface.
     - Testcontainers integration tests.
   - **Part B (done, 2026-11-29, branch `m1-worker`):** worker generate endpoint and API HTTP client (replacing the stub, which stays for tests as `ttl.generator.mode=stub`), `GET /lessons/{id}`, and the items below.
   - **End-to-end check (PR CI, compose job):** `deploy/compose/e2e/run.sh` mints RS256 tokens with a throwaway key whose JWKS a static container serves as the issuer. It then drives `POST /courses` through the API to the real worker (fake provider), checks the stored rows in Postgres, and validates every `GET /lessons/{id}` body against `contracts/llm/lesson-content`. The API runs its production `JwtDecoder` unchanged. The part A `test` profile cannot be used here: its decoder and key exist only on the test classpath.
   - **Provider schema derivation:** the `Derive` function, the Gemini capability profile, golden snapshot tests, `CONTRACTS_DIR` loading with fail-fast; Docker builds and compose `build.context` move to the repo root.
   - **Probes:** API liveness and readiness groups; worker `/readyz` (contracts loaded; the Kafka condition is added in M2).
2. **Async:** Kafka consumer groups, transactional outbox relay, job and lesson state machines, `course.outlined` step, `lesson_id` keying, SSE with snapshot on connect and 15s keep-alive (`GET /jobs/{id}` already shipped in M1 part A and stays as the polling fallback). Also:
   - **Topic provisioning:** `deploy/kafka/topics.txt`, `create-topics.sh` (rejects `_`), and the compose `kafka-init` service.
   - **Event versioning check** in every consumer: unknown `schemaVersion` → DLQ, no retry, error log.
   - Worker `/readyz` adds the consumer-group-joined condition.
   - **Part A (done, 2026-11-29, PR #6):** topic provisioning; V3 `outbox` table and relay (QUEUED → OUTLINING on publish); worker consumer group for `course.requested` → `course.outlined`, with commit-after-publish, DLQ for invalid and unknown-version events, and `/readyz` gated on the group join; API consumer for `course.outlined` (modules, QUEUED lessons, `lesson.requested` fan-out in one transaction) with the same DLQ rules. The API's pipeline mode stays **`sync` by default** so `main` still generates whole courses; `async` is complete up to fan-out and tested end to end in CI.
   - **Part B (done, 2026-11-29, branch `m2-async-b`):** worker `lesson.requested` → `lesson.completed`; the API applies results with conditional updates and finishes jobs (COMPLETED, PARTIAL or FAILED) and courses; `GET /jobs/{id}/events` (SSE) with in-process fan-out; async is the only mode: the sync path, the API's worker HTTP client, `ttl.pipeline.mode`, the worker's `POST /v1/generate` with `DEV_GENERATE_ENDPOINT` and `LESSON_CONCURRENCY`, and `contracts/http` are removed. The e2e follows a whole course over SSE. Still no retries, DLQ replay, sweeper or Groq (M3).
3. **Reliability:** `POST /jobs/{id}/cancel` (cancel flag, enrollment-only cancel for shared jobs), `POST /lessons/{id}/regenerate` (the only way out of PARTIAL), the worker's `lesson:{id}:lock` (the worker's first Redis client), validation and repair pipeline, retries with jitter, global per-provider limiter, a circuit breaker per provider, **Groq adapter (strict-mode capability profile) and Gemini → Groq failover**, DLQ + replay (all four `.dlq` topics), sweeper, graceful shutdown, manual `provider-smoke.yml` workflow. Kill-worker chaos test running in CI.
   - **Part A (done, 2026-11-30, branch `m3-reliability-a`):** worker retries (`MAX_ATTEMPTS`, exponential backoff with full jitter) and repair (once per attempt, with the original request), FAILED result plus DLQ copy for exhausted tasks, worker `/metrics` (repair success rate, retries, DLQ records); API DLQ records gain the provenance headers; `POST /admin/dlq/replay` with dry run (default) and once-only replay (V5 `dlq_replays`); the stuck-lesson sweeper. Fault injection (fake failure and invalid-JSON rates) drives the worker tests and the CI e2e. Not yet: Groq, circuit breaker, rate limiter, `lesson:{id}:lock`, cancel, regenerate, chaos test.
   - **Part B (done, 2026-11-30, branch `m3-reliability-b`):** Groq adapter (strict schema derived from the contracts, golden snapshots, ordered per-model rotation on 429), per-provider circuit breakers, Gemini → Groq failover chain (`LLM_PROVIDERS`), Gemini daily-quota detection, the provider and model that served each lesson (V6, `generatedBy`), failover and breaker metrics, and the `chaos` CI job (kill-worker, provider outage). Not yet: rate limiter, `lesson:{id}:lock`, cancel, regenerate, graceful-shutdown review, `provider-smoke.yml`.
   - **Prerequisites that block `POST /lessons/{id}/regenerate`** (left by M2 part B; regenerate must not ship until both are done):
     - **Blocking: SSE dedupe must key on revision.** Each stream drops a lesson event unless it moves that lesson's status forward. That holds only while a lesson moves forward within one revision. Regeneration moves a lesson from SUCCEEDED or FAILED back to QUEUED, so with a status-only key the new revision's QUEUED and its result look like steps back or repeats, are dropped, and the client never sees the regenerated content. The dedupe key must be `(lessonId, revision, status)`, with a higher revision always forwarded, and lesson deltas and snapshots must carry `revision`. Add an SSE test that regenerates a SUCCEEDED lesson on an open stream and asserts the new content's event arrives.
     - **Decide: time out to PARTIAL, not FAILED, when some lessons succeeded.** Today a timed-out job turns its course FAILED even if most lessons succeeded. The next request then regenerates the whole course: the succeeded lessons are thrown away and their provider quota is spent again. FAILED is right while PARTIAL has no exit. Once regenerate exists, a job that times out with `done_lessons > 0` should finish as PARTIAL, with its missing lessons marked FAILED so regenerate can fix them; only a job with no succeeded lesson stays FAILED. Make the change in the same PR as regenerate, or record why not.
4. **Cost controls:** dedupe hit metrics, per-user bucket + daily quota (Bucket4j on Redis), `llm_calls` accounting, equivalent-cost report.
   - **Done (2026-11-30, branch `m4-cost`):** per-user Redis token bucket (Lua, fails open) and Postgres daily generation quota on `POST /courses`, both `429` + `Retry-After`; worker per-provider, per-model RPM limiter in Redis (fails open), lifting the one-record-at-a-time rule; V7 `llm_calls` (every reported call, estimated cost from the configurable `ttl.cost.prices`) and `course_requests` (GENERATED / RETRIED / DEDUPLICATED); `GET /admin/cost-report` (`admin:reports`): calls, tokens, estimated cost per model, top courses and users, dedupe hit rate and savings; Redis in health (`dependencies` group), deliberately not in readiness. Also one active generation per user (`409` with the running `jobId`). Not done: Groq token-based limiting; SSE fan-out over Redis pub/sub moved to M5 (it only matters with several API replicas).
5. **Deploy (before the UI):** Terraform + k3s + Cloudflare Tunnel + CI/CD (`deploy.yml`) + Prometheus/Grafana/OTel, the topic-provisioning `Job`, and liveness, readiness and startup probes as defined in [Health probes](#health-probes). This exposes arm64 and memory problems early, and observability exists before the numbers are needed.
   - **Also:** Redis pub/sub SSE fan-out across API replicas (`PUBLISH job:{id}`, see [SSE](#sse)), moved here from M4: it only matters once the API runs more than one replica.
   - **Part A (done, 2026-12-01, branch `m5-deploy-a`), no cloud account needed:** multi-arch (amd64 + arm64) images for api, worker and web built on native runners in every PR and pushed to GHCR on merges to `main` (`deploy.yml`; web gets a `Dockerfile` and nginx config); Kustomize manifests for the whole stack (`deploy/k8s`: Postgres, Kafka KRaft, Redis, `kafka-init` Job, two API replicas, two workers, web, Traefik ingress with `/api` on the same origin, memory request = limit, no CPU limits) and the probes above; Prometheus (7-day retention, alert rules) and Grafana (provisioned dashboard) on the existing metrics, after giving the API a Prometheus endpoint; Redis SSE fan-out with resync; Terraform for the VM (`VM.Standard.A1.Flex` as a literal, budget alert, backup bucket) with the CI guardrail and its test, written and validated, never applied. Verified on a local k3d cluster: `deploy/k8s/local/up.sh` then `deploy/k8s/e2e.sh` (the compose e2e through the ingress, plus web app, actuator not public, fan-out across replicas, every replica scraped). CI jobs `terraform` and `k8s` (the same k3d run). Not done: Tempo and the OTel Collector (nothing emits traces yet), the VM itself.
   - **Part B (needs the OCI account):** `terraform apply`, k3s on the VM, Cloudflare Tunnel, the `deploy` job (SSH through the tunnel, `deploy/k8s/deploy.sh overlays/oci`, GitHub Environment with approval), GHCR packages made public, the nightly `pg_dump` CronJob, the off-box k6 run.
6. **Product surface + numbers:** minimal React UI, YouTube (one search per module, cached in Postgres), PDF export, k6 run against the fake provider, README with architecture diagram and measured results.
   - **Part A (done, 2026-11-30, branch `m6-ui`), built before M5:** `web/` (React 19, Vite 8, TypeScript): Auth0 sign-in with the Google connection, and for the local compose stack a dev-server-only sign-in that mints tokens with the e2e `jwt.sh` (the key never reaches the browser); prompt form (one `Idempotency-Key` per topic; `409` links to the running course, `429` counts down `Retry-After`); course list; course page with live progress over SSE; lesson viewer (every block type, highlighted code, answerable MCQs); an engineering panel (job state, stream reconnects and snapshots, provider/model per lesson, failed calls, repairs, failovers, model switches, redeliveries). API: `GET /courses` and `GET /jobs/{id}/calls`. The dev server proxies `/api`, so the API needs no CORS. CI job `web`; the compose e2e covers both new endpoints. Not yet: regenerate and cancel in the UI (no endpoints), YouTube, PDF, k6, README numbers.
   - **Part B (done, 2026-12-01, branch `m6-polish`):** YouTube in the API (V8 `video_cache`; one search per distinct normalised module query, after the outline commits, on a background virtual thread; key in a header, server-side only; on `quotaExceeded` nothing is cached and searches stop until midnight Pacific; modules always carry a `videoSearchUrl` fallback); `GET /lessons/{id}/pdf` (OpenPDF with embedded Liberation fonts, `409` without content); the web client shows module videos and downloads PDFs; k6 load test (`loadtest/`, compose override `docker-compose.loadtest.yml`, manual `loadtest.yml` workflow); README with architecture diagram and results; `docs/demo-script.md`; four ADRs in `docs/adr/`. The compose e2e checks the PDF and the video fallback. Not done: M5 (so no off-box load test), regenerate and cancel.

## Stretch

Hinglish text-to-speech, per-user course forks and versioning UI, semantic search over lessons with pgvector (could also give semantic course dedupe: "Intro to Python" ≈ "Python basics").

## Zero-Cost Hosting

The whole project runs at ₹0 if every account stays on a free-only plan.

| Part | Where | Free limit / risk / mitigation |
|---|---|---|
| React frontend | The same k3s cluster (nginx pod behind the ingress) | Served on the same origin as `/api`, so the API has no CORS (M6 part A, CLAUDE.md). Replaces the original Vercel plan. |
| Public HTTPS for API | Cloudflare Tunnel (free) | No domain purchase, no open ports. Cloudflare's idle timeout is covered by the 15s SSE keep-alive. |
| API, Go workers, Kafka (KRaft, 1 broker), Postgres, Redis | OCI Always Free, one Ampere A1 VM running k3s | Plan assumes 2 OCPU / 12 GB RAM and 200 GB block storage (boot volume included). **Verify the current A1 allowance in the OCI console before sizing Terraform; the figure is not confirmed.** Charge risks: upgrading to Pay As You Go; Terraform creating a non-A1 shape or an OCI Load Balancer; installing the OCI cloud-controller-manager (turns `LoadBalancer` Services into paid LBs). |
| LLM (primary) | Gemini API via Google AI Studio | Free tier, **Flash-Lite by default** (about 15 RPM / 500 requests a day; Flash about 5 RPM / 20 a day; Pro not on the free tier: verify on the AI Studio rate limit page). See [Free-tier budget](#free-tier-budget). The key's GCP project has **no billing account linked**; linking one moves the key to paid tier. Free-tier prompts may be used for training, so no user PII in prompts. |
| LLM (failover) | Groq | Free tier, no card. OpenAI-compatible API. `gpt-oss-120b`, `gpt-oss-20b` and `qwen3.8-27b` each allow 30 RPM, 1,000 RPD, 8,000 TPM and 200,000 TPD, per model (verified in the Groq console, 2026-11-29). See [Free-tier budget](#free-tier-budget). |
| Videos | YouTube Data API v3 | 10,000 units/day; `search.list` costs 100. One search per module, cached in Postgres `video_cache`. On `quotaExceeded`, render a YouTube search link instead. No billing, so no charge risk. |
| Auth | Auth0 free plan | No card. |
| Container registry | GHCR, public images | Public images are free. Private packages have a small storage quota. |
| CI/CD | GitHub Actions, public repo | Free minutes and free native arm64 runners for public repos. No self-hosted runner on the VM: fork PRs could run code there. |

### Resource Budget (2 OCPU / 12 GB, arm64; verify allowance in console)

| Component | Replicas | Memory request = limit | CPU request | Key settings |
|---|---|---|---|---|
| OS + k3s (server, containerd, CoreDNS, Traefik, metrics-server) | – | ~1.5 GB reserved | 300m | `--kube-reserved`, `--system-reserved` |
| Kafka (KRaft, 1 broker) | 1 | 1.5 GB | 300m | `KAFKA_HEAP_OPTS=-Xms512m -Xmx768m`; RF=1, `min.insync.replicas=1` |
| PostgreSQL 16 | 1 | 1 GB | 250m | `shared_buffers=256MB`, `work_mem=8MB`, `max_connections=50` |
| Redis 7 | 1 | 384 MB | 50m | `maxmemory 256mb`, `volatile-lru` (only TTL'd keys can be evicted) |
| API (Spring Boot, Java 21) | **2** | 1 GB each | 300m each | `-XX:MaxRAMPercentage=65`, virtual threads, startupProbe 60s, Hikari pool 10 per replica. Two replicas so SSE fan-out across replicas is real (M5). |
| Worker (Go) | 2 | 256 MB each | 100m each | `GOMEMLIMIT=200MiB` |
| Web (nginx, static) | 1 | 64 MB | 20m | Was on Vercel in the first plan |
| Prometheus | 1 | 768 MB | 150m | 7-day retention, 30s scrape |
| Grafana | 1 | 256 MB | 50m | |
| ~~OTel Collector + Tempo~~ | 0 | ~~256 MB + 512 MB~~ | – | Not deployed (M5 part A): neither service emits traces yet |
| Init containers (`wait-for-topics`), `kafka-init` Job | – | 256 MB / 384 MB | – | Only while starting; not counted in the steady state |
| **Total** | | **≈ 7.9 GB** | **≈ 1.9 cores** | ≈ 4 GB left for page cache and spikes |

Every pod sets a memory request equal to its limit and no CPU limit (to avoid CFS throttling). All PersistentVolumes go on the block volume through `local-path`. All images are multi-arch with arm64.

**Guardrails:**
- Never upgrade OCI to Pay As You Go.
- Set an OCI budget alert at ₹1.
- Terraform pins `VM.Standard.A1.Flex`, and a CI check rejects any other shape.
- No OCI Load Balancer and no cloud-controller-manager.
- The Gemini key's GCP project has no billing account.
- Every pod has a memory limit.
- Nightly `pg_dump` to OCI Object Storage (free tier).
- The VM can be rebuilt from Terraform + cloud-init in under 30 minutes.

**Idle reclaim (verify in console):** my understanding of Oracle's policy is that an Always Free VM is reclaimed as idle only if CPU, network and memory (A1) all stay under 20% at the 95th percentile for 7 days. This stack holds about 65% of memory, which would rule that out. **This is not confirmed: check the current policy in the OCI docs or console.** Either way, the defence is fast rebuild plus backups, not artificial load.

## Cut List (if time is short)

Cut from the top:
1. Stretch items.
2. Server-side PDF: replace with print CSS and the browser's "Save as PDF".
3. YouTube API: have the LLM return a search query and render a `youtube.com/results?search_query=` link.
4. Tempo/tracing backend: keep OTel instrumentation and export to collector logs. Metrics only in Grafana.
5. Terraform: replace with a documented cloud-init script. Keep k3s.
6. Auth0: replace with a dev-issued JWT signed by the API. Per-user limits still work.
7. Frontend polish beyond the three screens.

**Never cut:**
- Transactional outbox
- API-owned state machine with conditional updates
- Idempotent consumers
- Course dedupe with enrollments
- Retries + DLQ + replay
- Sweeper
- Gemini → Groq failover with circuit breakers
- Fake LLM provider
- Kill-worker chaos test
- Prometheus metrics
- k6 run
- ADRs

## Known Limitations

- **Stuck-job clock starts at relay publish, not worker pickup.** `jobs.last_progress_at` is first set by the relay's QUEUED → OUTLINING update, when it publishes `course.requested`; the API never learns when a worker actually consumes it. So time a job spends waiting in a Kafka backlog counts against `ttl.jobs.max-age`, and a long enough backlog can time out a job that never stalled. Accepted for now: the guard stays the job-level bound (the M3 sweeper works on lessons and does not finalise jobs), and its 1h is well above a normal backlog. **If it needs fixing:** the worker publishes a progress event (e.g. on picking up the task) and the API consumes it and sets `last_progress_at`, like every other state change. Never a direct DB write from the worker: the API owns job state.

- **Sweeper clock starts at enqueue, not worker pickup.** Same cause as above: a lesson waiting in a Kafka backlog longer than `ttl.sweeper.queued-timeout` (10 min) is re-enqueued although nothing is wrong. Until the worker's `lesson:{id}:lock` lands, the duplicate can cost a second LLM call; the API keeps only the first result. With a real provider at one record at a time, a backlog of more than ~150 lesson tasks reaches that. Keep the timeout above the longest expected backlog; the same progress event would fix both.
- **Sweeper attempts and worker attempts multiply.** `ttl.sweeper.max-attempts` (deliveries) and the worker's `MAX_ATTEMPTS` (tries per delivery) are separate bounds with the same default, so a lesson can see 3 × 3 attempts. Both are finite, so it cannot loop forever.

- **Groq's strict schema is much looser than the contract.** Groq documents only `type`, `properties`, `required`, `additionalProperties`, `items`, `enum`, `anyOf`, `description` and `$ref` for strict mode, so every length, count and range bound is dropped (see `worker/internal/llm/groq/testdata/derived.*.changes.txt`): Groq is not held to exactly 4 MCQ options or 3–5 lessons per module, and repair carries more of the load than on Gemini. The `provider-smoke.yml` workflow (M3, not built yet) should test whether strict mode accepts `minItems`/`maxItems`, and the profile should keep them if it does.
- **Groq daily-quota exhaustion is detected by parsing the error message text.** Groq documents no header or error code for it: its `x-ratelimit-*-tokens` headers are per minute, and its 429 bodies are not documented. The adapter treats a 429 whose message says "per day", "(TPD)" or "(RPD)" as a daily limit and sets the model aside for the "try again in" duration it names (else `retry-after`, else 1 hour). **This will break if Groq rewords the message:** a daily limit then looks like a per-minute one, so the model is retried after a short wait and keeps answering 429, and Groq's breaker never trips for quota (it can still open on repeated failures). **Untested against the real API:** the wording comes from Groq's error format as commonly reported, not from a recorded response; `provider-smoke.yml` (M3, not built yet) should record a real one.
- **Gemini's daily reset is assumed to be midnight Pacific**, from the `QuotaFailure` violation's `PerDay` quota id; not verified.

- **Groq is paced by requests only, not tokens.** The plan's token buckets ("reserve `max_completion_tokens` plus the estimated input, refund from usage") cannot work as written: a lesson call reserves `GROQ_MAX_COMPLETION_TOKENS` (8,192) plus ~2k input, which is more than Groq's whole 8,000 TPM per model, so no reservation would ever fit. Groq's token limits are instead handled reactively: its 429 sets the model aside until its retry-after and the call moves to the next model. A token limiter needs a realistic per-call estimate (medians from `llm_calls`) rather than the maximum.
- **Fail open means unpaced while Redis is down.** Both limiters let calls through when Redis is unavailable: the per-user bucket stops limiting request bursts (the Postgres daily quota still bounds generations), and the worker's RPM limiter stops pacing, so a real provider sees 429s until Redis returns (the retry loop and the breaker absorb them).
- **Cost estimates are fixed at write time.** `llm_calls.est_cost_usd` uses the price table when the call is recorded; changing a price does not reprice history, and a call recorded with no matching price stays unpriced. Gemini calls are priced by the concrete `modelVersion` they report; Google's pricing page does not say which model `gemini-flash-lite-latest` points to.
- **Calls refused locally are recorded.** A call the limiter (or Groq rotation) refused without sending is in usage, and so in `llm_calls`, as `RATE_LIMITED` with latency 0 and no tokens. It costs nothing, but counts in the report's call totals by outcome.
- **A video lookup that finishes after the Kafka offset commit is lost on restart, with no redelivery.** The API handles `course.outlined`, commits its transaction and the offset, and only then starts the YouTube lookups on a background thread. If the API stops before they finish, nothing in the event flow retries them: Kafka has already moved past the record, and a redelivered outline is IGNORED. The only recovery is the catch-up on read: opening the course, or a later course with the same queries, starts the lookup again. A course nobody opens keeps its search links until someone does. Videos are optional (a module always has its search link), so this never fails a lesson. **If it needs fixing:** write a pending-lookup row (or an outbox row for an internal `module.videos.requested`) in the outline transaction and have a scheduled job work through it.
- **The quota day is UTC; Gemini's is Pacific.** The per-user daily quota resets at midnight UTC, Gemini's daily quota (assumed) at midnight Pacific.

## Review Status

Reviewed on 2026-11-29 against the original "Brief for Claude Code". The full review, kept unchanged as a record, is in `PLAN-REVIEW.md`. The decisions taken are folded in above.

## Changelog

**2026-12-01: Milestone 5 part A (images, k8s, observability, Redis fan-out, Terraform); what the plan got wrong**

| Change | Why |
|---|---|
| **The frontend is served from the cluster, not Vercel** | Zero-Cost Hosting still put the UI on Vercel with "API CORS allows only the Vercel domain", which M6 part A and CLAUDE.md rule 8 (no CORS, `/api` same-origin) had already ruled out. The web app is an nginx pod behind the same ingress; it was missing from the Resource Budget (64 MB). |
| **The budget had one API replica; M5 needs several** | The Resource Budget lists the API at 1 replica, yet the same milestone's Redis fan-out exists only for multiple replicas. k8s runs 2 × 1 GB, paid for by not deploying Tempo and the OTel Collector (768 MB); the total stays ≈ 7.9 GB. |
| **"Prometheus with the existing metrics": the API exported none** | The API had Micrometer meters but no Prometheus registry, and actuator exposed only `health`. Adding `/actuator/prometheus` on the shared port would have published it through the same-origin ingress at `/api/actuator/prometheus`. Actuator now runs on a management port in k8s (8081) that the ingress never reaches; on the public port the endpoint is denied. |
| **There is no OTel instrumentation to collect** | The budget has an OTel Collector and the cut list says "keep OTel instrumentation", but neither service has an OTel SDK: `traceparent` is passed through Kafka headers and DLQ replay, never created. Tempo was out of scope here anyway; the Collector would receive nothing, so it was left out too. |
| **Redis pub/sub fan-out loses messages; the plan's design would leave streams stuck** | "Every replica subscribes and forwards" assumes delivery. Pub/sub is fire-and-forget, and Redis is optional by design (M4), so an event published while Redis or a replica's subscription is down is gone. A stream on another replica then never sees the job finish and sits there until its 30-minute timeout. Streams now re-read their job when the subscription comes back and every 60 s while idle, sending a snapshot only if something changed. Also found: Spring's listener container runs each message on its own thread by default, which can reorder a job's lesson counters; delivery is now in order per replica, and a stream never lowers the counters it sent (two replicas' events can still interleave). |
| **The first Redis subscription made Redis a startup dependency** | Found by the reviewer subagent, then reproduced by a test: with Redis unreachable at boot, the listener container's `start()` threw and the API context failed (`Failed to start bean 'redisJobEventRelay'`). In k8s, where nothing waits for Redis, a Redis restart during an API rollout would have crash-looped the API. The subscription now starts on its own scheduled thread and retries every 5 s; `RedisDownAtStartIT` boots the API against a dead Redis port, and `RedisFanoutIT` starts a replica while Redis is paused and checks that it subscribes once Redis is back. |
| **Probes and scraping needed more care than "as already defined"** | Kafka's readiness probe started a JVM (`kafka-broker-api-versions.sh`) every period; on 2 busy OCPUs a slow start would drop the only broker from its Service. It is a TCP check now. The metrics Services publish unready pods, or an unready replica would vanish from Prometheus instead of showing up as down. `wait-for-topics` gives up after 15 minutes so a failed `kafka-init` shows as a failing init container. |
| **"The Job is applied before the apps on every deploy" does not rerun it** | A finished Job is left alone by `kubectl apply`, and one whose template changed (a new `topics.txt` changes its ConfigMap's hash) is rejected as immutable. `deploy.sh` deletes it before applying. Nothing in the plan made the apps wait for it either (compose has `service_completed_successfully`); the API and worker now wait for every declared topic in an init container. |
| **Kustomize cannot read `deploy/kafka/topics.txt` from `deploy/k8s/base`** | Kustomize loads files only under a kustomization's own directory. `deploy/kafka` and `deploy/observability` are kustomizations themselves, included by the base, so `topics.txt` stays the single declaration with no copy. |
| **Kubernetes service links would break Kafka and the API** | Each pod gets `<SERVICE>_PORT=tcp://…` variables for every Service in its namespace. The `apache/kafka` image turns every `KAFKA_*` variable into broker config, so a Service named `kafka` injects `KAFKA_PORT`; the API reads `REDIS_PORT` as the Redis port. Verified on k3d: a pod in the namespace gets `KAFKA_PORT=tcp://10.43…:9092` and `REDIS_PORT=tcp://10.43…:6379`. Every pod sets `enableServiceLinks: false`. |
| **Stripping `/api` needs a Traefik CRD** | A standard Ingress cannot rewrite paths. The `/api` route uses a Traefik `Middleware` (k3s ships Traefik), and since Traefik applies middlewares per Ingress object, `/api` and `/` are two Ingresses. |
| **"Native arm64 images" became multi-arch, and "public GHCR" is a manual step** | The task asked for amd64 + arm64 (CI runners and laptops are amd64 too). Each arch builds on its own native runner and the digests are merged into one manifest. GHCR creates a new package as private, and `GITHUB_TOKEN` cannot change that: each package must be made public once by hand before the VM can pull without credentials (part B). |
| **The web image needs Auth0 at build time** | Vite bakes `VITE_AUTH0_*` into the bundle, so one image cannot be configured per environment; CI passes them from repository variables. The local k3d overlay uses the e2e token issuer, and the web app's dev sign-in exists only on the Vite dev server, so the UI cannot sign in on k3d (the e2e drives the API instead). |
| **The A1 guardrail had to forbid variables, not just other values** | "A CI check rejects any other shape" is only true if the shape is a literal: a `var.shape` could be overridden from a tfvars file the check never sees. `check-guardrails.sh` fails on any non-literal or non-A1 `shape`, on any load balancer resource, and if the OCPU/memory ceilings are removed; its own test proves each case. |
| **Ubuntu on OCI blocks k3s pod traffic** | OCI's Ubuntu images ship an iptables `REJECT` rule on `FORWARD`, which breaks pod-to-pod traffic; cloud-init removes it. Known from OCI and k3s reports, **not verified**: nothing has been applied. |
| **The budget alert can only fire on spend above zero** | A budget of ₹1 with an alert at ₹1 is the closest OCI allows; there is no "any spend" rule. |

**2026-12-01: Milestone 6 part B (YouTube, PDF, k6, README); what the plan got wrong**

| Change | Why |
|---|---|
| **A lost video lookup is caught up on read** | The plan put the lookup "when the API handles `course.outlined`", outside the transaction, but said nothing about losing it. It runs in the background after the offset is committed, so a restart mid-lookup loses it with no redelivery. A redelivered outline is IGNORED (the job already moved on), so nothing in the event flow would retry. Reading a course with uncached modules starts the lookup again, and a duplicate outline triggers one too. Both are cache-first, so they cost quota only for modules still missing. Found by the reviewer subagent; the first version only handled the duplicate. |
| **Quota exhaustion stops all searches until midnight Pacific, and caches nothing** | "On `quotaExceeded`, render a search link" covers the UI, not the server: without a block, every module of every later course spends a failed call (and log line) on a quota that is gone for the day. Caching an empty result instead would hide the module's videos for the whole cache TTL after the quota resets. The block is per replica and in memory: each replica, and each restart, spends one failed call. Other errors back off 10 minutes per query, so read-time catch-up cannot hammer a failing query. |
| **`video_cache` needed a normalisation and a TTL** | `query_norm` was never defined. It is now NFKC, lowercase and collapsed whitespace, so "Kafka  Basics" and "kafka basics" share a row. Results are refreshed after 30 days (`cache-ttl`). |
| **The YouTube key goes in a header, not `?key=`** | Google's documented form puts the key in the URL, which ends up in exception messages and any logged URL. `x-goog-api-key` keeps it out of both. |
| **The PDF needs fonts the plan did not choose** | The PDF's built-in fonts are WinAnsi only, so `→`, Greek or Cyrillic in model output would come out as `?`. The embedded Liberation fonts cover Latin, Greek and Cyrillic but not Devanagari, CJK or emoji, so the Hinglish stretch goal would need another font. A `409` for a lesson without content was also unplanned. Its first version set a `status` property that overwrote the problem's own `status` (now `lessonStatus`). |
| **The per-user guards make a realistic load test measure the limiter** | 5 generations a day, a burst of 5 and one active generation per user are right for production, but a few hundred simulated users each sending many requests would mostly get fast `429`s. The load-test override raises the quota and bucket. `409` stays, counted as an expected answer. |
| **"p95 off-box" cannot hold yet** | The plan says to run k6 off the VM under test, but M5 (the VM) is not built. The published numbers come from one laptop running both the stack and k6, and say so. |
| **The dedupe hit rate, as specified, measures the workload** | With a fixed set of 50 topics, every topic is generated once and every later request joins, so the rate converges to 1 − 50/requests (95.9% at 1,225 requests: exactly that). The finding that does describe the system is that 6 wording variants per topic never made a second course (50 courses for 50 topics). Tokens saved are fake-provider tokens and mean nothing in money. |
| **The fake provider cannot replay recorded latencies** | The plan's fake has "fixed, normal, or replay of recorded samples" latency, and every benchmark was to use real samples. Only fixed latency plus uniform jitter exists, and no real samples have been recorded (no real calls are logged yet). Compose also did not pass `FAKE_LATENCY_JITTER` or `FAKE_SEED` to the worker until now. |
| **Cost per course is still an estimate from planning figures** | The plan wanted it from `llm_calls`, but every logged call so far is from the fake provider, whose token counts (~550 per call) are far below the ~4,000 planned. The README prices the planning figures and labels them as such. |
| **The chaos number is a range, and the 200-course run was never done** | "316 lessons" is the best of six green CI runs (245–316): the fake outline's shape, and so the lesson count, varies per run. CI runs 16 courses with 5 kills. The plan's 200 courses with a kill every 30 s is still only documented, not run. |
| **Drain time is set by partition skew** | After the load test, the last courses waited on one partition's backlog (records in a partition are processed in order), not on total throughput. Keying `lesson.requested` by lesson id spreads a course but cannot balance a burst. |
| **ADRs were skipped until the end** | `docs/adr/` (six ADRs) was in the repo layout and on the "Never cut" list, but no milestone listed it, so none were written while building. Four short ones were written at the end of this milestone (outbox, lesson-id keying, provider failover, shared courses). Kafka KRaft, API-owned state and the fake provider are covered by this file and `CLAUDE.md`, not by ADRs. |
| **Measurable outcomes still unmeasured** | Parallel vs sequential generation time, JSON validity per real provider, and failover share and latency are in the plan's outcomes but not in the README: the first needs a dedicated run, the other two need real-provider calls. |


**2026-11-30: Milestone 6 part A (UI); what the plan got wrong**

| Change | Why |
|---|---|
| **`GET /courses` built now** | It has been in Core APIs since the first plan, but no milestone listed it, so M1–M4 shipped without it. The UI's first screen needs it. |
| **New `GET /jobs/{id}/calls`** | The plan asks for an engineering view of providers, retries and failover, but gave it no data source a user can read: `llm_calls` was reachable only through the admin cost report, and SSE carries statuses only. |
| **Retries show after the fact, not live** | Calls are reported in the result event, so the API learns of a retry only once the lesson finishes. Live retry or failover events need the worker progress event that [Known Limitations](#known-limitations) already proposes for the stuck-job and sweeper clocks. |
| **"Failover" = a provider change; a model change is a "model switch"** | Groq's per-model rotation and the `fake,fake` chain (used by `chaos/provider-outage.sh` and for local demos; the fakes differ only by model) are moves within one provider. Comparing providers alone hid the fake chain's failover completely. |
| **SSE auth needs a token per connect, and a forced reconnect** | "fetch-event-source can send `Authorization`" was true but not enough; see [SSE](#sse). |
| **Local sign-in without Auth0** | The plan assumed Auth0 for the UI, but the compose stack has no tenant (the API gets a placeholder issuer and answers 401). The dev server mints tokens with the e2e issuer's key, so the API's production JWT path still runs. Auth0 itself is configured by env and not exercised here. |
| **CORS was never planned** | A UI on another origin needs CORS on the API, including `Access-Control-Expose-Headers: Retry-After`, without which the 429 countdown cannot read the header. The dev server proxies `/api` instead; M5's ingress must do the same. |
| **PARTIAL has no way out in the UI** | The plan's "UI shows Regenerate on failed lessons" depends on `POST /lessons/{id}/regenerate`, still blocked on the M3 prerequisites (SSE dedupe by revision). The UI marks failed lessons and says regenerate is not available. A FAILED course does have a way out: requesting the topic again, which the UI offers. |
| **The UI came before deploy** | The milestones put deploy (M5) before the UI. Part A was built first, at the owner's request, so the UI has run only against compose, behind the Vite proxy. |
| **The lesson contract is richer than "heading, paragraph, code, MCQ"** | `contracts/llm/lesson-content` also has `callout` and `list` blocks, and MCQs are their own array, not a block. The renderer covers all of them and skips unknown block types. |

**2026-11-30: Milestone 4**

| Change | Why |
|---|---|
| **Redis is not a readiness dependency** | The plan put Redis in readiness from M4, but the same milestone makes rate limiting fail open: with Redis in readiness, a Redis outage takes every replica out of rotation and blocks all requests, the outcome fail-open exists to prevent. Redis is in the `dependencies` health group instead. |
| The daily quota is in **Postgres** (`course_requests`), not Bucket4j on Redis | The quota counts new *generations*, and only the deciding transaction knows whether a request generates (dedupe, FAILED retry). A Redis counter cannot be atomic with that decision: it would count requests that roll back, or miss concurrent ones. Postgres also keeps the quota working when Redis is down. |
| The per-user bucket is a small Lua script, not Bucket4j | One atomic script with the Redis server clock is all the bucket needs; it keeps fail-open, timeouts (200 ms) and the 429's `Retry-After` in our code, and adds no dependency. |
| The worker limiter paces RPM per provider **and model**; no token buckets | Gemini's and Groq's limits are per model. Token reservation as specified cannot fit Groq's 8,000 TPM (see [Known Limitations](#known-limitations)). |
| The workaround being replaced is `CONSUMER_CONCURRENCY=1` | The task called it `LESSON_CONCURRENCY=1` from M1; that variable (the sync path's lesson parallelism) was removed in M2 part B. The rule since then was one *consumed record* at a time with a real provider. It now applies only without `REDIS_ADDR`. |
| No `model_prices` table: prices are configuration, matched by **model prefix**, and the cost is labelled an estimate everywhere | Calls report concrete model versions (`gemini-3.1-flash-lite-…`), so exact-name keys would miss; a config list is easier to correct than a seeded table. Free-tier calls are not billed, so "cost" can only be an estimate at paid list prices. |
| `llm_calls` gains `event_id`/`seq` (unique), `course_id` and the estimated cost; calls are recorded even for stale results; also from `course.outlined` | Without a key, a redelivered event would double-count; a redelivered *task* made real calls, so its "stale" result's usage still counts. The plan wrote calls only from `lesson.completed`, missing the outline's. |
| A user's cost is the jobs they requested; dedupe savings are the joined job's calls | The plan said "per user" without saying how a shared course's cost is split. Charging the requester makes joins free, which is what dedupe saves. |
| Redis-backed SSE fan-out (`PUBLISH job:{id}`) moved to **M5** | The plan tied it to "when the API gets a Redis client" (M4), but it only matters with several API replicas, which arrive with the deploy. |
| **1 active generation per user** returns `409` with the running `jobId` and `courseId` | The plan stated the rule but no response. 409 (not 429: waiting is not what resolves it, the running job finishing is) carries the job to follow, so the client can show progress instead of an error. A stuck job must not lock a user out, so the stuck-job guard runs first. |
| `JobStreams` restarts its executor on `start()` | Found here: a second test context (rate limits) made Spring pause the shared one (`stop()`), and SSE then failed with `RejectedExecutionException` (500) when it resumed. A lifecycle bean must survive stop/start. |

**2026-11-30: Milestone 3 part B**

| Change | Why |
|---|---|
| Groq models in the order 120b, **qwen3.8-27b**, 20b, with their API ids (`openai/…`, `qwen/…`) | The plan had 120b, 20b, qwen and bare names. The order was set for part B; Groq lists Qwen as a preview model, which the plan did not mention. |
| Groq uses **strict** structured output for all three models; strict mode drops every length/count/range bound; nulls in Groq output are removed before validation | The plan said "JSON or structured-output mode where the model supports it" and "make optional ones nullable", but not what that costs: Groq documents few strict-mode keywords, and a nullable optional field comes back as `null`, which the contract (no nulls anywhere; a test checks) would reject. |
| Own breaker instead of `sony/gobreaker` | "Open until the quota resets" needs an open-until time; gobreaker's open timeout is fixed. |
| Groq's quota is per **model**: a model is set aside inside the adapter, and Groq's breaker trips only when every model is out | The plan put quota exhaustion on the provider breaker; one exhausted model would then have taken all of Groq out. |
| Daily vs per-minute limits are told apart (Gemini: `QuotaFailure` `PerDay`; Groq: the 429 message) | The plan assumed the worker knows a daily quota ran out; neither API says so plainly (see [Known Limitations](#known-limitations)). |
| **A retry prefers a provider that has not failed**; a rejected request (bad key) or a quota moves on within the same call | Found by the provider-outage chaos test: a lone task (the outline) spent all `MAX_ATTEMPTS` (3) on a dead primary before reaching `BREAKER_FAILURES` (5), so the course failed with a healthy secondary. A breaker alone fails over only under concurrent load. |
| "Every provider's breaker open" **waits** within the task's deadline instead of being terminal | Terminal would fail every task during a short outage of all providers, and with a single-provider chain (tests, the e2e) a run of injected failures would fail lessons outright. |
| Usage records calls made inside one request (`Earlier`): a rate-limited model or provider before the one that served | Otherwise failover hid the calls it cost, and M4's `llm_calls` accounting would miss them. |
| Lessons store `generated_by_provider` / `generated_by_model` (V6) | The plan recorded providers only per call, in usage the API logs at debug level, so which provider served a lesson was not kept anywhere. |
| Chaos in CI is scaled down: 16 courses, 5 SIGKILLs 20 s apart, two workers | The plan's 200 courses with a kill every 30 s is too long for PR CI. Kills closer together than the consumer session timeout (15 s) plus a rebalance keep the group from ever settling (observed at 8 and 12 s). The compose stack also had only one worker, with a fixed host port; `docker-compose.chaos.yml` adds `worker-2`. |
| The failover-latency metric is not a dedicated metric | Per-call latency is in usage and `ttl_worker_served_total` gives the failover share; a latency histogram per provider waits for the M5 observability work. |

**2026-11-30: Milestone 3 part A**

| Change | Why |
|---|---|
| The sweeper re-enqueues **QUEUED** lessons, not GENERATING ones | Lessons have no GENERATING status (V1 allows PENDING, QUEUED, SUCCEEDED, FAILED): the API never learns a worker started one. Only jobs have GENERATING. |
| The sweeper does **not** finalise jobs ("non-terminal for more than 30 minutes" removed) | It contradicted the stuck-job guard (1h without progress, M2 part B), and age since creation is the measure M2 already found wrong. The guard stays the job-level bound. |
| A task is up to 3 attempts of **call + one repair**, so up to 6 calls, not "at most 3 LLM calls per lesson"; invalid-after-repair is **retryable**, not terminal | The plan said both "at most 3 attempts with backoff" and "at most 3 calls: call, repair, regenerate"; they cannot both hold. Treating invalid output as terminal would make one bad response fail a lesson. The free-tier budget's worst case is updated (186, not 91). |
| Repair requests carry the original request | A repair given only truncated JSON cannot know what lesson was asked for. |
| Replay is **state-aware, once-only and dry-run by default**, with a `topic` filter; `dlq_replays` (V5) records each replay | A blind re-publish of `lesson.requested` would reopen a FAILED lesson outside the state machine (and SSE would drop it), and calling the endpoint twice would publish everything twice. |
| Replay is **bounded by the max attempt count** per event (`eventId` in `dlq_replays`), not only once per DLQ record; refusals are `EXHAUSTED` | Found in review before merge. Each re-dead-lettering lands at a new offset, so once-per-record let a poisoned record loop DLQ → source → DLQ as often as the endpoint was called, and replaying a lesson task raised `lessons.attempts` past the sweeper's bound while resetting its clock. |
| Admin = the Auth0 RBAC permission `admin:dlq` in the token's `permissions` claim | "Admin only" was never defined. |
| API DLQ records also carry `source_topic`, `source_partition`, `source_offset` | The plan listed them for the worker only; replay needs them from all four DLQs. |
| The sweeper's attempt bound (`ttl.sweeper.max-attempts`, deliveries) is separate from the worker's `MAX_ATTEMPTS` (tries per delivery), both default 3 | "The same max attempt count" would conflate two counters on two services; see [Known Limitations](#known-limitations). |

**2026-11-29: Milestone 2 part B**

| Change | Why |
|---|---|
| A course whose lessons **all** failed finishes **FAILED** (job and course), not PARTIAL; the job's `error` says "all N lessons failed" (PARTIAL: "k of N lessons failed") | The plan defined PARTIAL as "≥1 FAILED, rest SUCCEEDED" and FAILED only for the outline, leaving all-failed undefined. As PARTIAL it would be a course with no content that dedupe serves to everyone forever, because only FAILED courses are retried. |
| `done_lessons` counts SUCCEEDED only; `failed_lessons` counts FAILED; progress is their sum | The plan named the counters without saying whether "done" includes failures. |
| `lesson.completed` is applied only if the lesson belongs to the event's course **and** is still at the event's `revision`; an unsupported `contentSchemaVersion` is dead-lettered as `INVALID_EVENT` | The conditional update in the plan only checked status. Matching course and revision makes events for another course, or results for an old revision (regeneration, M3), harmless. Nothing said what the API does with a content version it cannot store. |
| SSE: subscribe **before** reading the snapshot, publish only **after commit**, and per stream forward only events that move the client's state forward; `job.status` carries a full snapshot; event ids are per-connection | "Snapshot then deltas" alone has two races: a change between snapshot and subscription is lost, and a delta already in the snapshot arrives as a duplicate. A client connected during OUTLINING also had no way to learn the lessons, because the plan's `job.status` delta carried only the status. |
| Open SSE streams get a **`server.shutdown`** event (`{reason: "SHUTDOWN"}`) and are closed before the web server's graceful shutdown. Only `job.finished` means the job is over; any other close means reconnect | `server.shutdown: graceful` waits for active requests, and a stream can last 30 minutes. Found in review: the first version closed streams with no event, so a client could not tell a shutdown from the end of the job and might stop reconnecting. |
| The worker publishes a FAILED `lesson.completed` for a failed lesson but does **not** dead-letter it; generation failures reach the DLQ with M3's retries | The plan says terminal failures go to the DLQ *and* `lesson.completed` FAILED, but "terminal" means "after retries", and M2 has none. Part A did the same for outlines. DLQs in M2 hold only events that cannot be processed (invalid or unknown version). |
| The worker's `POST /v1/generate`, `DEV_GENERATE_ENDPOINT`, `LESSON_CONCURRENCY` and `contracts/http` are **removed**, not just switched off in compose | With the flag gone, keeping the endpoint would expose an unauthenticated whole-course generator that spends LLM quota. Provider smoke testing is the manual `provider-smoke.yml` / `go test -tags smoke` path. |
| The fake provider keys a lesson's deterministic output on `lessonId` + `revision` (it used topic and module/lesson index) | `lesson.requested` carries neither the topic nor positions. The new key also makes a redelivered task give the same result. |
| Compose: the API no longer depends on the worker | A sync-mode leftover: the API never calls the worker. |
| `POST /lessons/{id}/regenerate` and the worker's `lesson:{id}:lock` added to Milestone 3 | Neither was in any milestone. Without regenerate, a PARTIAL course's failed lessons can never be fixed; without the lock, a redelivered lesson task calls the LLM again. |
| **Stuck-job guard** (`ttl.jobs.max-age`, `TTL_JOB_MAX_AGE`, default 1h): a QUEUED, OUTLINING or GENERATING job that has made **no progress** for that long is failed (`TIMED_OUT: no progress for PT1H`) with its course when it is read. Progress is `jobs.last_progress_at` (V4): the clock starts at relay publish (the relay's QUEUED → OUTLINING update, made when it publishes `course.requested`; not when a worker consumes it, see [Known Limitations](#known-limitations)), restarts when the outline arrives (→ GENERATING) and at every lesson result, each set in the UPDATE that makes that change; a job still QUEUED is measured from its `created_at`. The reads are `GET /jobs/{id}`, `GET /jobs/{id}/events`, `GET /courses/{id}`, and a `POST /courses` that would join it (which then retries the course). There is no scheduler, so a job nobody reads stays as it is. Late results never reopen it | Found in review. Without the guard, a lost lesson result (e.g. a dead-lettered `lesson.completed`) left the job GENERATING forever, with SSE clients reconnecting every 30 minutes and new requests joining a job that would never finish. It is a bound until M3's sweeper, not a replacement. The first version measured from creation, so with a real provider at one record at a time, a job slowly getting results behind a backlog would be failed while still making progress; measuring from the last result fails only jobs that have stopped. The second version still measured from creation until the first lesson result, so time spent before the relay published the job, and the wait for its first result after the outline, counted against it; the clock now starts at relay publish and restarts with the outline. A job the relay has not yet published (QUEUED) still counts from creation. |

**2026-11-29: Milestone 2 part A**

| Change | Why |
|---|---|
| API `ttl.pipeline.mode` (`TTL_PIPELINE_MODE`): **`sync` (default) or `async`**. Kafka beans (relay, listeners, DLQ handler) exist only in async mode; sync mode never connects to Kafka | Part A ends at lesson fan-out, so async cannot finish a course yet. Keeping sync as the default keeps `main` working between parts A and B; part B makes async the only mode. |
| The relay sets **QUEUED → OUTLINING** when it publishes `course.requested`, in the transaction that marks the row published. The outline handler accepts a job in QUEUED **or** OUTLINING | Decision 1: QUEUED means "not yet handed to Kafka". A fast worker can return the outline before the relay's transaction commits, so QUEUED must be accepted; the relay's update is conditional and leaves a job that moved on alone. |
| Outline handling is idempotent through the conditional job transition (`... AND status IN ('QUEUED','OUTLINING')`, also matching `course_id`); duplicates, late events for a failed job, and events for another course's job change nothing | The plan's rule for every transition, applied to the outline step. |
| The API validates every consumed event against `contracts/events` (on its classpath through `processResources`), after the `schemaVersion` check. Invalid events go straight to the DLQ with `error_class=INVALID_EVENT`; other failures are tried 4 times with backoff, then dead-lettered (`PROCESSING_ERROR`) | Same poison-record policy as the worker: a record that can never be processed must not block its partition. |
| Worker `CONSUMER_CONCURRENCY`: partitions processed at once (default 12 with the fake provider). **Real providers must use 1**: startup fails otherwise | Decision 3: no rate limiter until M3, and a burst of parallel calls exceeds Flash-Lite's ~15 RPM. |
| Worker `POST /v1/generate` only with **`DEV_GENERATE_ENDPOINT=true`** (off by default); kept as a whole-course provider smoke test | Decision 5: the API must not depend on it. Until part B removes the sync path, compose turns it on because the API's sync mode still calls it. |
| SSE fan-out is **in process** until M4; Redis pub/sub across replicas arrives with the API's Redis client | Decision 2: M2 runs one API replica, and the API has no Redis client before Bucket4j (M4). |
| Cancel endpoint moved to **M3** | Decision 4: it was in the state machine but not in the M2 list. |
| Token-usage logging stays as it is: `usage` is still sent in `course.outlined` (the contract requires it) and the API only logs totals; no `llm_calls` table yet (M4) | A few courses a day do not need accounting yet. |
| Published outbox rows are deleted after **7 days** (`ttl.outbox.retention`), hourly, in batches; V3 adds a partial index on `published_at` | The outbox otherwise grows forever. Seven days matches the source topics' Kafka retention. |
| Worker DLQ records also carry `source_topic`, `source_partition` and `source_offset`; API DLQ records carry `consumer=api` | Replay (M3) needs to know where a record came from and which side dead-lettered it. |
| `docker compose up --wait` does not wait for the one-shot `kafka-init` when no service depends on it; the apps (and CI) depend on it with `service_completed_successfully` | Found while testing: with only the infra services, `--wait` returns while `kafka-init` is still running. |

**2026-11-29: Gemini free-tier limits corrected**

| Change | Why |
|---|---|
| Primary Gemini model is **configurable (`GEMINI_MODEL`), defaulting to Flash-Lite** (`gemini-flash-lite-latest`); the worker records each response's `modelVersion` | The plan assumed a usable generic free tier. Recent reports put Flash at about 5 RPM / 20 requests a day and Flash-Lite at about 15 RPM / 500, with Pro unavailable on the free tier. Only Flash-Lite can generate more than one course a day. Sources disagree on version IDs, so the default is Google's moving alias rather than a pinned version that might not exist. |
| New **Free-tier budget** section: calls per course, generation-time, daily-capacity and demo-seeding estimates, all marked "verify on the AI Studio rate limit page" | The plan had no generation-time or seeding estimates. At ~15 RPM, the rate limit (≥ ~4 s per call), not latency, sets the time per course, and about 31 typical courses a day is the ceiling. |
| Groq stays the failover, configured with a **model list** (`gpt-oss-120b`, `gpt-oss-20b`, `qwen3.8-27b`) whose console-verified per-model limits are 30 RPM, 1,000 RPD, 8,000 TPM and 200,000 TPD | A second Gemini model would not add an independent quota or survive a Gemini outage. Per-model limits make a model list worth about three times one model. |
| Groq limiter buckets count **tokens per minute and per day, per model**; failover estimates added (~2.5–3 min and ~9–10 typical courses a day across the three models, at an assumed ~4k tokens per lesson call) | At ~4k tokens per call, 8,000 TPM allows ~2 calls a minute, so an RPM-only limiter would let Groq hit its token limits and fail with 429s. |
| Milestone 1 real-provider runs use `LESSON_CONCURRENCY=1` | M1 has no limiter or retries, so a parallel burst of a typical 16-call course exceeds ~15 RPM and fails on a 429. |

**2026-11-29: Milestone 1 part B findings folded in**

| Change | Why |
|---|---|
| Milestone 1 gains an **automated end-to-end check** in the PR compose job (API → worker → Postgres → `GET /lessons`) | Finding 1. M1 is "thin end to end", but the plan defined no end-to-end test; at the end of part B each side was only tested against the shared contracts, never against the other. |
| The e2e uses a **CI-minted key and a static JWKS issuer** container, not the `test` profile | Finding 2. The local-key `test` profile is test-classpath only (`TestJwtConfig`, a key generated per JVM, `application-test.yml`), so a packaged API cannot start with it. The issuer route also exercises the production decoder (JWKS fetch, `iss`, `aud`, `exp`). |
| API readiness is Postgres only until Redis is used (M4) | Finding 3. The probes section listed Redis, which the API has no client for before Bucket4j. |
| Worker `/readyz` text corrected for M1 | Finding 4. "Workers serve no traffic" holds from M2; in M1 the API calls the worker synchronously, so its readiness gates the API. |
| `GET /jobs/{id}` removed from the M2 list | Finding 5. It shipped in M1 part A. |

**2026-11-29: Milestone 1 part B**

| Change | Why |
|---|---|
| API `ttl.generator.mode` defaults to **`worker`** (`WorkerCourseGenerator`, JDK `HttpClient`); `stub` is kept for tests and offline runs | The stub was only a stand-in; tests still need a generator without a running worker. |
| API read timeout (`WORKER_READ_TIMEOUT`, 150s) is longer than the worker's `GENERATE_TIMEOUT` (120s) | The worker then reports its own `TIMEOUT` with usage, instead of the API dropping the connection. |
| A failed job's `error` is the worker's `CLASS: message`, cut to 500 characters; per-call usage is only logged until `llm_calls` (M4) | Users see why generation failed; token accounting stays in M4. |
| `GET /lessons/{id}` returns position, status, `contentSchemaVersion` and `content` (null until SUCCEEDED), with the course's enrollment check | Same no-existence-leak rule as courses and jobs. |
| Docker builds use the **repo root** as context with a root `.dockerignore`; the worker image ships `contracts/{llm,events,http}` at `CONTRACTS_DIR=/contracts` | The worker fails fast without its schemas, and the old per-service contexts could not reach `contracts/`. |
| Worker `-healthcheck` probes `/readyz`; compose starts the API only after the worker is healthy | Compose dependencies wait on readiness, not just liveness. |

**2026-11-29: Milestone 1 part A findings folded in**

| Change | Why |
|---|---|
| Idempotency moved from `UNIQUE (requested_by, idempotency_key)` on `jobs` to a dedicated **`idempotency_keys`** table storing the request hash and response | Finding 1. A deduplicated request creates no job, so its key had nowhere to live and key reuse with a different body went undetected. |
| **24-hour key expiry**: lookups ignore older rows, a claim upserts over an expired row, and an hourly batched `@Scheduled` cleanup uses a `created_at` index (V2) | Expiry was unspecified; without it the table grows forever and keys can never be reused. |
| Topic normalisation **keeps `+ # . - / &`**, removes apostrophes, and turns only sentence punctuation into spaces; requires a letter or digit; 200 code points before and after NFKC | Finding 2. Stripping all punctuation merges "C++", "C#" and "C" (and ".NET" with "net"). |
| **A FAILED course is retried** by the next request (locked reset to GENERATING, new job) instead of being deduplicated against | Finding 3. The unique dedupe key otherwise makes a failed topic permanently unrecoverable. |
| On retry, **every enrollment's `via_job_id` is repointed at the new job**, and `GET /courses/{id}` exposes `currentJobId` | Finding 4. Users enrolled during the failed attempt were left following a superseded job. |
| `GET /jobs/{id}` visible to the requester **and to anyone enrolled in the course** | Finding 4. Deduplicated users are handed another user's job ID. |
| `GET /courses/{id}` returns structure and lesson summaries only; lesson content comes from `GET /lessons/{id}` (part B) | Finding 5. The plan said both serve content; a full course with content is around 600 KB. |
| **`Idempotency-Key` required** (1–255 visible ASCII, per user); a replay must match the exact body | Finding 6. Requiredness and format were unspecified. |
| `POST /courses` returns **`202` even in synchronous mode**; outcome is read from the job | Finding 7. Keeps the contract stable for M2's async flow. In M1 a generation failure is visible only in the job. |
| `OUTLINING` documented as unused in synchronous mode | Finding 8. One call produces the outline and lessons. |
| Dropped `INDEX (topic_norm, prompt_version) WHERE status = 'READY'` | Finding 9. The unique `(topic_hash, prompt_version)` constraint already serves the lookup. |
| `jobs` gains `CHECK ((kind = 'LESSON_REGEN') = (lesson_id IS NOT NULL))`; Milestone 1 split into part A (done) and part B | Matches what V1 shipped, and records progress. |

**2026-11-29: Milestone 0 findings folded in**

| Change | Why |
|---|---|
| New **Provider schema derivation** section: `contracts/llm/` stays the only source; each adapter derives its accepted subset at startup from a capability profile; dropped constraints are logged; derived schemas are golden-snapshotted in tests; the full contract validates every response; manual provider acceptance smoke test | M0 finding 1. Providers reject parts of JSON Schema (`oneOf`, `const`, `if/then`, length limits; strict-mode rules), so the contracts can't be sent as-is, and hand-kept per-provider copies would drift. |
| New **topic provisioning**: `deploy/kafka/topics.txt` + idempotent `create-topics.sh`, run by a compose `kafka-init` service and a k8s `Job`; apps never create topics | M0 finding 2. Auto-creation is off, and nothing in the plan created topics with the right partitions and retention. |
| New **Health probes** section: API liveness = `/actuator/health/liveness`, readiness includes Postgres and Redis; worker `/healthz` + `/readyz` (Kafka joined, contracts loaded); API startupProbe | M0 finding 3. Plain `/actuator/health` as liveness would restart every API pod during a Postgres outage. |
| Spring Boot 3 → **4.2** in Architecture and Repo Layout | M0 finding 4. 4.2.0 is current and is what M0 uses. |
| Repo layout: single **`ci.yml`** replaces per-folder workflows; `deploy.yml` (M5) and manual `provider-smoke.yml` listed; Docker builds use the repo root as context | M0 finding 5, plus what derivation needs to include `contracts/` without copying files by hand. |
| `course.outlined` payload: embeds the LLM outline unchanged, **positions are array order**, `videoQuery` per module, no worker-side videos; `constraints` as `{min, max}` objects | M0 finding 6. Matches the contracts M0 shipped and the decision that the API does YouTube lookups. |
| Semantic checks rewritten: schema enforces counts, exactly 4 MCQ options and `answerIndex` 0–3; code checks duplicate options, duplicate lesson titles, title match, empty code | M0 finding 7. Bounds that the schema now enforces were listed as code checks. |
| New **Event versioning** subsection: unknown `schemaVersion` → DLQ with no retry, error-level log, own metric; consumer-first rollout rule. Added to the terminal error list | Decision on open point 8. Retrying an event the code cannot parse never helps. |
| Added `course.outlined.dlq` and `lesson.completed.dlq` (written by the API) | Consequence of the versioning rule: the API's consumers need somewhere to dead-letter too. |
| **`preferredProvider` dropped** from `course.requested`; contracts update scheduled in M1 | Decision on open point 9. Provider choice and failover are worker concerns. Note: `contracts/events/course.requested.schema.json` still has the field until M1. |
| **Topic naming constraint**: dots only, never underscores; enforced by `create-topics.sh` | Decision on open point 10. `.` and `_` collide in Kafka metric names. |
| **M1 task to replace placeholder names** (`dev.texttolearn`, `texttolearn/worker`, `text-to-learn.example` schema IDs) | Decision on open point 11. They were chosen before the GitHub repo existed. |
| Milestones: M0 marked done; M1, M2, M3 and M5 list the new tasks above | Keeps every new design item tied to a milestone. |

**2026-11-29: review folded in**

| Change | Why |
|---|---|
| Failover provider: OpenAI → **Groq** (OpenAI-compatible adapter); a circuit breaker per provider; small adapter interface for a third provider | OpenAI has no free tier, so it broke ₹0. A second Gemini model would fail in the same outage, so it would not demonstrate provider failover. |
| **Fake LLM provider required**, switched by config, with tunable latency and failure, 429 and invalid-JSON rates; all benchmarks run on it | Free-tier RPM limits cap real throughput. Without it, the numbers would measure the vendor's rate limiter, not this system. |
| Broker fixed as **Kafka KRaft, single broker** (Redpanda rejected) | The project should exercise real consumer groups, partition assignment and rebalancing. |
| **Course sharing:** courses deduplicated by `topic_hash` (unique with `prompt_version`), new `enrollments` table, no `owner_id` on courses, Redis outline cache removed | A unique constraint gives atomic dedupe and handles concurrent identical requests. `prompt_version` stops prompt changes from serving stale courses. The cache-hit metric now means dedupe rate and depends on the topic mix and normalisation, so that is documented. |
| **Transactional outbox** for job creation | Writing the DB and then Kafka separately could lose jobs, which would make "zero lost jobs" impossible to claim. |
| `lesson.requested` keyed by **lesson_id** (12 partitions) | Keying by course_id would put a course's lessons on one partition and serialise them. |
| Added `course.outlined` topic and outline step | The plan never said who generates the outline or how lessons get created. |
| API is the **sole writer of state**; explicit job and lesson state machines; conditional updates; sweeper; cancel endpoint | Gives one owner for the schema and transitions, safe redelivery, and recovery of stuck lessons. |
| Retries with jitter, global per-provider limiter, validation and repair pipeline (at most 3 LLM calls), manual offset commit, graceful shutdown | Turns "retries and DLQ" into a defined policy that protects free-tier quotas. |
| DLQ headers, `lesson.completed` FAILED path, `PARTIAL` job status, replay endpoint, DLQ alert | DLQ records are now actionable, and jobs still finish when lessons fail. |
| **YouTube: one search per module, cached in Postgres**, done by the API | One search per lesson would use up the daily quota in about 3 courses. Redis may evict, so the cache lives in Postgres. The API owns that table, so the lookup sits in the API and the workers stay LLM-only. |
| **Cloudflare Tunnel** for HTTPS, **15s SSE keep-alive** | The HTTPS Vercel page cannot call an HTTP API (mixed content). The tunnel avoids buying a domain. The keep-alive covers Cloudflare's idle timeout. |
| **SSE snapshot on connect**, fetch-based client with bearer auth, Redis pub/sub fan-out | Makes reconnects stateless, fixes `EventSource`'s missing auth header, and works with multiple API replicas. |
| **`contracts/` folder** for shared JSON Schemas | Stops the LLM and event schemas drifting between Java, Go and the web app. |
| **LLM code in Go from milestone 1** (API calls the worker over HTTP synchronously) | The original M1 Java LLM call would have been rewritten in Go in M2. |
| **Deployment moved before the UI** (M5 vs M6), plus a new M0 skeleton | Surfaces arm64 and memory problems early, and observability exists before the numbers are needed. |
| Added resource budget table, Groq/Auth0/GHCR/Tunnel rows, charge-risk notes, revised guardrails | Answers the brief's memory-fit and charge-risk questions with specifics. |
| "Keep the VM busy" guardrail dropped; idle-reclaim rule and 2 OCPU / 12 GB figure marked **verify in console** | Neither is confirmed. Artificial load is fragile; fast rebuild plus backups is the real defence. |
| Measurable outcomes rewritten: fake-provider configs stated, Zipf topic mix for dedupe rate, syntax vs semantic validity, failover metric, defined chaos test | Makes every number reproducible and honest about what it measures. |
| Core APIs: added `GET /jobs/{id}`, cancel, `GET /courses`, DLQ replay; regenerate made async; `POST /courses` returns `deduplicated` | Fills gaps found while defining the state machines and course sharing. |
| "Brief for Claude Code" replaced by "Review Status" | The brief has been answered. The original text is preserved in `PLAN-REVIEW.md`. |
