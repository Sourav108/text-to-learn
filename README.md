# Text-to-Learn

Type a topic and get a full course: an outline, lessons you can read in the browser or download as PDF, and a few videos for each module. You watch the course being written live, lesson by lesson.

Under the hood it is an asynchronous generation pipeline: a Spring Boot API, Go workers, Kafka with a transactional outbox, Postgres and Redis. The design, decisions and milestones are in [`PLAN.md`](PLAN.md).

## What it does

- **Courses from a topic.** `POST /courses` returns `202` at once; Go workers write the outline and then every lesson in parallel.
- **Live progress.** The web client follows each course over server-sent events, one event per finished lesson.
- **Lessons, PDFs and videos.** Lessons render in the browser, download as PDF, and each module shows YouTube videos found for it.
- **One course per topic.** Wording variants of the same topic (case, spacing, punctuation) join the existing course instead of generating a new one.
- **Failure handling built in.** Retries with backoff, output repair, dead-lettering with replay, and failover from Gemini to Groq behind circuit breakers.

## How it works

Generation is asynchronous end to end; there is no synchronous path.

- The API stores courses in Postgres, validates Auth0 JWTs, and serves `POST /courses`, `GET /courses`, `GET /courses/{id}` (with module videos), `GET /lessons/{id}`, `GET /lessons/{id}/pdf`, `GET /jobs/{id}`, `GET /jobs/{id}/events` (SSE) and `GET /jobs/{id}/calls` (the job's LLM calls).
- A minimal web client (`web/`) follows generation live, renders lessons, downloads them as PDF and shows each module's videos.
- Kafka topics are declared once in [`deploy/kafka/topics.txt`](deploy/kafka/topics.txt) and created by `create-topics.sh` (the compose `kafka-init` service). Applications never create topics.
- **Pipeline:** `POST /courses` returns `202` at once and writes `course.requested` to a transactional outbox; a relay publishes it. The Go worker (a Kafka consumer group) generates the outline and publishes `course.outlined`. The API stores modules and QUEUED lessons and fans out one `lesson.requested` per lesson, then looks up one YouTube search per module in the background. Workers generate lessons in parallel and publish `lesson.completed`. The API stores each result, counts it, and finishes the job as COMPLETED, PARTIAL (some lessons failed) or FAILED (all failed). Every transition is a conditional update, so duplicate events change nothing.
- **Progress over SSE:** a snapshot on connect, then one event per finished lesson and per status change, with a `: ping` keep-alive every 15 s. A reconnect never needs replay.
- The worker uses the **fake** provider by default and Gemini when configured, and validates every LLM output and every event against `contracts/`. It retries failed calls with backoff and jitter and repairs invalid output once per attempt; tasks that still fail are dead-lettered, and an admin endpoint replays dead-lettered records. Providers form a failover chain (Gemini, then Groq), each behind its own circuit breaker, and a global per-provider rate limiter in Redis keeps calls inside each model's requests-per-minute limit. Every LLM call is recorded with its tokens and an **estimated** cost (see [Cost controls](#cost-controls)).

## Architecture

```mermaid
flowchart LR
  B["Browser<br/>React + Vite"] -- "/api (same origin)<br/>REST + SSE" --> API
  subgraph API["API · Spring Boot (sole writer of state)"]
    direction TB
    C["controllers<br/>courses, lessons, jobs, PDF"]
    O["outbox relay"]
    L["Kafka consumers<br/>outline, lesson results"]
    V["video lookup<br/>(after commit)"]
  end
  API <--> PG[("Postgres<br/>courses, lessons, jobs,<br/>outbox, llm_calls, video_cache")]
  API -. "rate limit<br/>(fails open)" .-> R[("Redis")]
  O -- "course.requested<br/>lesson.requested" --> K[["Kafka (KRaft)"]]
  K -- "course.outlined<br/>lesson.completed" --> L
  K <--> W["Go workers<br/>consumer group ttl-worker<br/>validate · repair · retry · DLQ"]
  W -. "RPM limiter<br/>(fails open)" .-> R
  W --> P1["Gemini"]
  W -. "failover" .-> P2["Groq"]
  W -. "tests, benchmarks" .-> P3["fake provider"]
  V -- "search.list<br/>(key server-side)" --> YT["YouTube Data API"]
```

- **One writer.** Only the API writes Postgres; the worker has no database driver and reports through Kafka. Every state change is a conditional update, so a redelivered event is a no-op.
- **Nothing synchronous between them.** The API never calls the worker: `POST /courses` commits a job and an outbox row in one transaction and returns `202`; the relay publishes after commit.
- **Contracts first.** `contracts/` holds the JSON Schemas for every Kafka event and LLM output; both services validate against the same files.
- Design, trade-offs and what changed while building: [`PLAN.md`](PLAN.md); its [Known Limitations](PLAN.md#known-limitations) lists what is knowingly not handled. Decisions: [`docs/adr/`](docs/adr/README.md). A recording walkthrough: [`docs/demo-script.md`](docs/demo-script.md).

## Results

Every number below comes from the **fake LLM provider**. Free-tier Gemini and Groq rate limits would otherwise set the pace, and the numbers would measure the vendor's limiter, not this system. Each number states its fake-provider settings.

| What | Result | How it was measured |
|---|---|---|
| **Zero lost jobs under worker kills** | **16 courses, 5 SIGKILLs mid-generation, zero lessons lost, in each of six CI runs: 245–316 lessons per run.** Every run ended with 16/16 courses COMPLETED, every lesson SUCCEEDED and nothing left QUEUED (largest run: [46423786092](https://github.com/Sourav108/text-to-learn/actions/runs/46423786092)). | `chaos/kill-worker.sh` in the `chaos` CI job: two workers, a worker SIGKILLed after 8 s then every 20 s, 5 times; fake latency 1 s, 3 partitions at a time per worker. The lesson count varies per run because the fake outline's shape does. |
| **p95 API latency under load** (single laptop, not a server figure) | `POST /courses` **10.7 ms**, `GET /courses/{id}` **6.3 ms**, `GET /courses` **5.4 ms** (median 5.0 / 2.3 / 2.0 ms); 6,135 requests at 36.7/s, 0% errors. **Measured on one laptop running both k6 and the full stack** (Docker Desktop, Apple Silicon): load generator and system under test share the CPU, there is no network hop, and nothing else is representative of a deployed server. Treat it as a regression baseline, not capacity. | `loadtest/run.sh` (k6 1.8.3), 30 VUs for 2 min, 200 users. Fake provider: 1 s per call, 5% failures, 5% invalid JSON. Generation ran throughout and afterwards: all 50 courses COMPLETED (965 lessons, 0 failed), the last 416 s after the first request, median 176 s per course (a 12-partition backlog; one worker at 12 calls at a time). See [Load test](#load-test-k6). |
| **Course dedupe** | **Six wording variants per topic always collapsed to one course:** 50 topics × 6 variants (case, spacing, punctuation, quotes) produced exactly 50 courses, and no variant started a second generation. | Same run: Zipf (s = 1) over the 50 topics. The hit rate from that run is not quoted as a result: with a fixed topic list it is about 1 − topics/requests, a property of the test list rather than the system. Real traffic with a long tail of topics will join far less often. `GET /admin/cost-report` reports the live rate. |
| **Estimated LLM cost per course** | **≈ $0.06** on Gemini 3.1 Flash-Lite, **≈ $0.025** on Groq `gpt-oss-120b` (paid list prices); **$0 billed** on the free tiers used here. With dedupe hit rate *h*, cost per request is (1 − *h*) × that. | An **estimate from planning figures**, not measured: no real-provider calls have been logged yet. Typical course = 1 outline + 15 lessons = 16 calls, ≈ 31.5k input + 30.5k output tokens (PLAN.md, Free-tier budget), +10% for retries and repairs, priced with `ttl.cost.prices`. Replace with `GET /admin/cost-report` once real calls are logged. |

## Status

Milestones 0 to 4 and 6 are done: the pipeline, reliability, cost controls, the web client and the measured results below. Milestone 5, the cloud deploy, is not done: the container images build in CI and the Terraform and Kubernetes files are written, but nothing has been deployed, so there is no live site yet.

## Repository layout

| Path | What it is |
|---|---|
| `api/` | Spring Boot 4.2 service (Java 21, Gradle): Flyway schema, Auth0 resource server, outbox relay, Kafka consumers, course/job/lesson endpoints, SSE. |
| `worker/` | Go 1.27 service: Kafka consumer group (franz-go) with fake and Gemini providers, retries and repair; serves `/healthz`, `/readyz` and `/metrics`. |
| `contracts/` | JSON Schemas for LLM output and Kafka events, with fixtures. See [`contracts/README.md`](contracts/README.md). |
| `deploy/compose/` | Local stack: Postgres 16, Kafka 4.3 (KRaft, single broker) with the one-shot `kafka-init`, Redis 7. |
| `deploy/kafka/` | `topics.txt` (the single topic declaration), `create-topics.sh` and its test, `wait-for-topics.sh` (k8s init containers). |
| `deploy/k8s/` | Kustomize: `base/` (the whole stack), `overlays/local` (k3d) and `overlays/oci` (the VM), `deploy.sh`, `local/up.sh`, `e2e.sh`. See [Kubernetes](#kubernetes-k3d). |
| `deploy/observability/` | Prometheus config and alert rules, the Grafana dashboard, and their k8s manifests. |
| `deploy/terraform/` | `oci/`: the Always Free VM (A1 shape only), network, block volume, budget alert, backup bucket. `check-guardrails.sh`: the CI check that rejects any other shape. Written, never applied from CI. |
| `web/` | React + Vite + TypeScript client: sign-in, prompt form, course list, live progress over SSE, lesson viewer, engineering panel. See [`web/README.md`](web/README.md). |
| `chaos/` | Kill-worker and provider-outage tests against the compose stack (CI job `chaos`). See [`chaos/README.md`](chaos/README.md). |
| `loadtest/` | k6 load test (`loadtest/k6/courses.js`) and its runner `loadtest/run.sh`; manual workflow `loadtest.yml`. See [Load test](#load-test-k6). |
| `PLAN.md`, `PLAN-REVIEW.md` | The design, milestones and changelog, and the review of the first plan whose changes were folded in. |
| `docs/` | [`adr/`](docs/adr/README.md): architecture decision records (outbox, lesson-id keying, provider failover, shared courses). [`demo-script.md`](docs/demo-script.md): how to record a course generating end to end. |
| `.github/workflows/` | `ci.yml`: every PR (lint, tests, contracts, web, compose e2e, chaos, terraform, k8s). `deploy.yml`: multi-arch images, pushed to GHCR on merges to `main`. `loadtest.yml`: manual k6 run. |

## Prerequisites

- **Docker** with Compose v2 (Docker Desktop is fine). Required.
- **JDK 17 or newer** to run Gradle. The build compiles with a Java 21 toolchain, which Gradle downloads if you don't have one.
- **Go 1.27** for the worker.
- **Node 22+** for contract validation and the web client.

Without a local JDK or Go, use the container commands in [Without local toolchains](#without-local-toolchains).

## Run it locally

### Quick start: the whole app in a browser

Needs Docker and Node 22+. No API keys: the worker uses the fake provider.

```sh
deploy/compose/e2e/jwt.sh keys                       # throwaway signing key for local sign-in
FAKE_LATENCY=1s docker compose -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.e2e.yml --profile apps up -d --build --wait
cd web && npm ci && npm run dev                      # http://localhost:5173
```

Sign in with any name (dev sign-in), enter a topic, and watch the course generate. Add `YOUTUBE_API_KEY=...` to the compose command for real module videos. For real lessons set `LLM_PROVIDERS=gemini,groq` with `GEMINI_API_KEY` and `GROQ_API_KEY`; see [Run the worker](#3-run-the-worker) for the free-tier limits. The steps below run each part on its own.

### 1. Start the infrastructure

```sh
docker compose -f deploy/compose/docker-compose.yml up -d --wait
```

`--wait` returns once all healthchecks pass. The one-shot `kafka-init` creates the topics from `deploy/kafka/topics.txt` a few seconds later and exits 0 (`docker compose -f deploy/compose/docker-compose.yml ps -a kafka-init` shows it). It is idempotent and reruns on every `up`.

| Service | Host address | Address from other containers |
|---|---|---|
| Postgres | `localhost:5432` (user, password and database: `texttolearn`) | `postgres:5432` |
| Kafka | `localhost:9092` | `kafka:19092` |
| Redis | `localhost:6379` | `redis:6379` |

### 2. Run the API

The API needs Postgres and Kafka from step 1 (Flyway migrates Postgres on startup; Kafka at `KAFKA_BOOTSTRAP_SERVERS`, default `localhost:9092`) and two Auth0 settings. Courses only get generated while a worker (step 3) is running; the API never calls it directly:

```sh
cd api
export AUTH0_ISSUER_URI=https://<tenant>.auth0.com/   # trailing slash
export AUTH0_AUDIENCE=<your Auth0 API identifier>
./gradlew bootRun                    # http://localhost:8080/actuator/health
./gradlew check                      # formatting lint (Spotless) + tests (needs Docker)
./gradlew spotlessApply              # fix formatting
```

Tests start their own Postgres and Kafka (with the topics from `topics.txt`) with **Testcontainers**, so Docker must be running. They sign JWTs with a locally generated key (the `test` profile), so no Auth0 account is needed. No Go worker runs in the API tests: a test-only `FakeWorker` answers the topics a test asks it to serve, and can fail outlines or lessons, hold lesson results back, or send them twice. Other tests play the worker by producing its events by hand. Every event the fake sends is checked against `contracts/events`.

| Endpoint | Auth | What it does |
|---|---|---|
| `POST /courses` | Bearer, header `Idempotency-Key` (kept 24h) | Body `{"topic": "..."}`. Returns `202 {jobId, courseId, deduplicated}`. Equivalent topics share one course; a failed course is retried by the next request. `409 {jobId, courseId}` if this would start a second generation while one the user requested is still running; `429` with `Retry-After` past the per-user rate limit or daily generation quota (see [Cost controls](#cost-controls)). |
| `GET /courses/{id}` | Bearer, enrolled users | Course structure, lesson summaries, and `currentJobId` (the job to follow). Each module has `videos` (cached YouTube results, possibly empty) and `videoSearchUrl` (see [Videos](#videos-youtube)). |
| `GET /lessons/{id}` | Bearer, enrolled users | One lesson with its content (`contracts/llm/lesson-content`) and `generatedBy` (`{provider, model}` whose output was accepted; null until SUCCEEDED) |
| `GET /lessons/{id}/pdf` | Bearer, enrolled users | The lesson as an A4 PDF, generated on the server per request: content, MCQs, an answer key on its own page, and the module's videos or search link. `409` if the lesson has no content (`lessonStatus` says why) or a content version the renderer doesn't know. Fonts are the embedded Liberation TTFs: Latin, Greek and Cyrillic render; CJK, Devanagari and emoji do not. |
| `GET /jobs/{id}` | Bearer, requester or enrolled users | Job status and lesson counts (`doneLessons` succeeded, `failedLessons` failed); `error` says why a job failed or is PARTIAL. A running job with no progress for 1 hour (`TTL_JOB_MAX_AGE`; nothing since relay publish, the outline or the last lesson result for that long, or, while still QUEUED, created that long ago) is failed with `TIMED_OUT` when read, so a lost lesson result cannot leave it running forever. |
| `GET /jobs/{id}/events` | Bearer, requester or enrolled users | SSE progress stream, see below |
| `POST /admin/dlq/replay` | Bearer with the `admin:dlq` permission | Re-publishes dead-lettered records to their source topic. Query: `jobId` (optional), `topic` (one source or `.dlq` topic; all four if omitted), `dryRun` (**default `true`**: report only). See [Reliability](#reliability). |
| `GET /admin/cost-report` | Bearer with the `admin:reports` permission | LLM calls, tokens and **estimated** cost in `[from, to)` (ISO-8601 instants, default the last 7 days, at most 366), per model, top courses and top users (`top`, default 10), and dedupe savings. See [Cost controls](#cost-controls). |
| `GET /actuator/health/{liveness,readiness}` | none | Probes; readiness is Postgres only (not Redis, see [Cost controls](#cost-controls)) |
| `GET /actuator/health/dependencies` | none | Postgres and Redis, for dashboards; never a probe |

Errors are RFC 9457 problem details (`application/problem+json`).

**`GET /jobs/{id}/events`** sends JSON `data` in these events:

| Event | Data | When |
|---|---|---|
| `snapshot` | `{job, lessons: [{id, moduleId, modulePosition, position, title, status}]}` | First, with `retry: 3000`; again if the stream has to re-sync |
| `job.status` | same as `snapshot` | The job's status changed (QUEUED → OUTLINING → GENERATING → terminal). Lessons appear with GENERATING. |
| `lesson.completed` / `lesson.failed` | `{lessonId, status, totalLessons, doneLessons, failedLessons}` | A lesson finished |
| `job.finished` | `{status}` | The job is COMPLETED, PARTIAL, FAILED or CANCELLED; the server then closes the stream |
| `server.shutdown` | `{reason: "SHUTDOWN"}` | This API instance is shutting down; the server then closes the stream. The job is **not** finished: reconnect. |

**Only `job.finished` means the job is over.** Any other close (`server.shutdown`, the 30-minute timeout, a network drop) means reconnect, after the `retry` delay; the new stream starts with a fresh snapshot.

Idle streams get a `: ping` comment every 15 s (`ttl.sse.keep-alive`), and close after 30 minutes. Responses carry `Cache-Control: no-cache` and `X-Accel-Buffering: no`. Treat `snapshot` and `job.status` as replacing your state and the lesson events as patches. The server never sends a delta that the snapshot already contained, so a reconnect only needs the new snapshot. Browsers need a fetch-based client (for example `@microsoft/fetch-event-source`) to send the bearer token. Try it with curl:

```sh
curl -N -H "Authorization: Bearer $TOKEN" localhost:8080/jobs/<jobId>/events
```

#### Reliability

- **Worker retries and repair.** A task (one outline or one lesson) gets up to `MAX_ATTEMPTS` attempts (default 3). An attempt is one generate call plus, if the output fails schema or semantic validation, one repair call. Retryable failures (retryable provider errors, 429, invalid output) back off from `RETRY_BASE_DELAY` doubling to `RETRY_MAX_DELAY` with full jitter; terminal ones (safety blocks, non-retryable provider errors, the task timeout) end the task at once. A task that still fails publishes its FAILED result **and** a copy of the task on `<topic>.dlq`.
- **DLQ headers.** Every record on the four `.dlq` topics, from the worker or the API, carries `error_class`, `error_message`, `attempts`, `first_failed_at` and its provenance `source_topic`, `source_partition`, `source_offset`. The API's consumers retry a record 3 times (500 ms backoff, doubling) before dead-lettering it; invalid or unknown-version events go straight to the DLQ.
- **Replay** (`POST /admin/dlq/replay`). Each record is replayed at most once (recorded in `dlq_replays`, V5) and through the outbox, in one transaction per record. Results (`course.outlined`, `lesson.completed`) are re-published as they are; the API's conditional updates ignore stale ones. `course.requested` is replayed only while its job is QUEUED or OUTLINING. `lesson.requested` is replayed only while the lesson is still QUEUED at the record's revision, and counts as one more delivery; a lesson already reported FAILED is not reopened (that is what regenerate will be for). **Replay respects the attempt bound** (`TTL_SWEEPER_MAX_ATTEMPTS`, 3), so a poisoned record cannot loop DLQ → source → DLQ: replays are counted per envelope `eventId` (which survives every hop, while each re-dead-lettering gets a new offset), and an event is replayed only while `1 + replays` is below the bound; a `course.requested` also stops at envelope `attempt` 3, and a `lesson.requested` once the lesson has had 3 deliveries (sweeper re-enqueues included). Such records are reported as `EXHAUSTED`. The response lists every matching record with what was done and why. Admin access is the Auth0 RBAC permission `admin:dlq` in the token's `permissions` claim (turn on "Add Permissions in the Access Token" for the API).
- **Provider rate limiter.** With `REDIS_ADDR` set, every worker takes a slot from a shared bucket per provider and model in Redis before each call: one slot per `60s / (RPM - 1)`, so no minute holds more than `GEMINI_RPM` (15) or `GROQ_RPM` (30, per model) calls, across all workers and partitions. A call waits for its slot within its task's deadline; a slot further away is a retryable rate limit (a Groq model with no slot is skipped for the next). If Redis is unavailable the limiter **fails open** (`ttl_worker_rate_limit_fail_open_total`). Waits: `ttl_worker_rate_limit_waits_total`, `ttl_worker_rate_limit_wait_seconds_total`.
- **Failover and circuit breakers.** The worker calls the providers in `LLM_PROVIDERS` order, each behind its own breaker: `BREAKER_FAILURES` consecutive failures open it for `BREAKER_OPEN_FOR`, then one probe call closes or reopens it. While the primary's breaker is open, calls go to the next provider. A daily quota (Gemini's `PerDay` quota; Groq once every model is out) holds the breaker open until it resets, and the same call moves on at once; so does a rejected request (bad key). A retry tries a provider that has not failed since its last success first, so even a lone task fails over after one failed attempt. When every breaker is open, a call waits within its task timeout instead of failing. Metrics: `ttl_worker_breaker_state`, `ttl_worker_breaker_transitions_total`, `ttl_worker_failovers_total{from,to,reason}`, `ttl_worker_served_total{kind,provider,model}`, `ttl_worker_model_cooldowns_total`. Each lesson stores the provider and model that served it (`generatedBy`).
- **Stuck-lesson sweeper.** Every `TTL_SWEEPER_INTERVAL` (60 s), a lesson of a GENERATING job that has been QUEUED with no result for `TTL_SWEEPER_QUEUED_TIMEOUT` (10 min) is re-enqueued with its attempt count raised, until it has had `TTL_SWEEPER_MAX_ATTEMPTS` (3) deliveries; then it is FAILED (`TIMED_OUT`) and counted like a worker's FAILED result, so the job still finishes. The clock runs from when the lesson was (re-)enqueued, so keep the timeout above the longest Kafka backlog you expect. Safe on several API replicas (`FOR UPDATE SKIP LOCKED`, conditional updates).

#### Cost controls

All money figures are **estimates**: tokens priced at the paid-tier list prices in `ttl.cost.prices` (`application.yml`, USD per 1M tokens, sources noted there), **not billing data**. Free-tier calls are not billed at all. A call whose model matches no price is reported as unpriced, never as free.

- **Per-user rate limit** (`TTL_RATE_LIMIT_CAPACITY` 5, `TTL_RATE_LIMIT_REFILL_EVERY` 6 s): a token bucket in Redis on every `POST /courses` that is not an idempotent replay, joins included. Past it: `429` with `Retry-After`. **Fails open** if Redis is unavailable or slower than 200 ms (counted in `ttl.ratelimit.fail.open`): a Redis outage must not become an API outage. That is also why Redis is not part of readiness.
- **One active generation per user:** a request that would start a generation while a job the user requested is still QUEUED, OUTLINING or GENERATING gets `409` with that job's `jobId` and `courseId` (follow it instead). Joining an existing course is never refused, and a stuck job (past `TTL_JOB_MAX_AGE`) is failed rather than blocking.
- **Daily generation quota** (`TTL_DAILY_GENERATIONS` 5 per user per UTC day): only requests that start a generation (a new course, or a retry of a FAILED one) count; joining an existing course never does. Checked in Postgres, in the transaction that decides the request, so it is exact and does not depend on Redis. Past it: `429` with `Retry-After` until midnight UTC.
- **Calls and cost** (`llm_calls`, V7): every call in a `course.outlined` or `lesson.completed` event's usage, with provider, model, tokens, latency, outcome and the estimated cost at write time. A redelivered event is counted once; a redelivered task (a new event) is counted again, because it made real calls. Each call belongs to a job, so to a course, and to the user who requested that job: users who joined via dedupe cost nothing.
- **Dedupe** (`course_requests`, V7): every decided `POST /courses` is `GENERATED`, `RETRIED` or `DEDUPLICATED`. The hit rate is `DEDUPLICATED / all`; each hit saved the tokens and estimated cost of the generation it joined.
- **Report:** `GET /admin/cost-report` (above) sums all of this over a time range.

#### Videos (YouTube)

Each module's outline carries a `videoQuery`. After the API applies a `course.outlined` (outside its transaction, on a background virtual thread), it looks up **one YouTube search per distinct module query** and caches the results in `video_cache` (V8), keyed by the normalised query (NFKC, lowercase, whitespace collapsed). A redelivered outline, or another course with the same queries, reads the cache and costs no quota.

- **Key:** `YOUTUBE_API_KEY`, read by the API only and sent in the `x-goog-api-key` header (never in a URL, log or response). The web client never sees it: it only gets the cached results. Empty (the default, and in CI) turns lookups off.
- **Never fails a lesson.** Lookups run after fan-out has committed, so YouTube cannot block or fail generation. A module with nothing cached (lookups off, still pending, an error, or quota exhausted) has `videos: []` and a `videoSearchUrl`, which the UI shows as a "Find videos" link.
- **Quota:** the free 10,000 units/day buys 100 searches. On `quotaExceeded` the API writes nothing and skips every search until the next midnight Pacific (YouTube's reset), so an exhausted day costs one failed call per API replica (the block is in memory, so a restart costs one more), not one per module. Other errors are logged and counted, and that query is not tried again for 10 minutes.
- **Catching up:** the lookup is fire-and-forget, so a restart mid-lookup, an error or an exhausted quota can leave modules without videos. Reading the course (`GET /courses/{id}`) starts a lookup for modules with nothing cached, bounded by the cache, the quota block, the error backoff and one search per query in flight.
- **Settings:** `YOUTUBE_BASE_URL`, and in `application.yml` `ttl.youtube.max-results` (3), `timeout` (5 s) and `cache-ttl` (30 days). Metric: `ttl.youtube.lookups{outcome}` (`searched`, `cached`, `quota_exceeded`, `skipped_quota`, `skipped_error`, `error`, `in_flight`).

### 3. Run the worker

The worker joins consumer group `ttl-worker` on Kafka from step 1 and consumes `course.requested` and `lesson.requested`. It publishes `course.outlined` and `lesson.completed`; a task that still fails after its retries is published as a FAILED result and dead-lettered (see [Reliability](#reliability)). `/readyz` returns 200 once it has joined the group (and 503 before). `/metrics` serves Prometheus metrics, including `ttl_worker_repairs_total{kind,result}` (repair success rate), `ttl_worker_retries_total{kind,class}` and `ttl_worker_dlq_records_total{topic,error_class}`. Its tests run against an in-process Kafka (franz-go's `kfake`), so they need no Docker.

```sh
cd worker
go run ./cmd/worker                  # fake provider; reads ../contracts (CONTRACTS_DIR overrides)
go test -race ./...
golangci-lint run ./...              # needs golangci-lint v2
```

| Setting | Default | Meaning |
|---|---|---|
| `PORT` | `8081` | Listen port |
| `CONTRACTS_DIR` | `../contracts` | Schemas; startup fails if any is missing or invalid |
| `LLM_PROVIDERS` | `fake` (or `LLM_PROVIDER`) | The failover chain, primary first: `gemini,groq` for real use. `fake` may repeat (`fake,fake`) for failover tests; the second fake reports model `fake-2`. |
| `BREAKER_FAILURES`, `BREAKER_OPEN_FOR` | `5`, `30s` | Consecutive failures that open a provider's circuit breaker, and how long it stays open before one probe call decides |
| `GEMINI_API_KEY` | none | Required with `LLM_PROVIDER=gemini`. Use a key whose GCP project has no billing account. |
| `GEMINI_MODEL` | `gemini-flash-lite-latest` | Flash-Lite has the most free-tier headroom (about 15 RPM / 500 requests a day; Flash about 5 RPM / 20 a day; Pro none). **Verify on the AI Studio rate limit page.** Set a concrete ID to pin a version; `usage.calls[].model` records the version that answered either way. |
| `GROQ_API_KEY` | none | Required when `groq` is in the chain |
| `GROQ_MODELS` | `openai/gpt-oss-120b,qwen/qwen3.8-27b,openai/gpt-oss-20b` | Tried in order; each has its own free-tier quota. A 429 sets a model aside (until its retry-after, or its daily window) and the call moves to the next. `qwen/qwen3.8-27b` is a Groq *preview* model. |
| `GROQ_MAX_COMPLETION_TOKENS`, `GROQ_REASONING_EFFORT` | `8192`, `low` | Sent with every Groq call (Groq's own default of 1,024 tokens is too small for a lesson) |
| `KAFKA_BROKERS` | `localhost:9092` | Seed brokers, comma-separated |
| `KAFKA_GROUP` | `ttl-worker` | Consumer group |
| `CONSUMER_CONCURRENCY` | `12` (fake), `4` (real providers with `REDIS_ADDR`), `1` (real, no Redis) | Partitions processed at once; records within a partition are always in order. With a real provider and no rate limiter it **must be 1**: one record at a time is then what keeps a course under the free-tier RPM. |
| `REDIS_ADDR` | none | Turns on the global per-provider rate limiter (compose: `redis:6379`) |
| `GEMINI_RPM`, `GROQ_RPM`, `FAKE_RPM` | `15`, `30`, `0` | Requests per minute per model for the limiter; `0` is unpaced. Verify Gemini's on the AI Studio rate limit page. |
| `GENERATE_TIMEOUT` | `120s` | Budget for one task (one outline or one lesson), retries included |
| `MAX_ATTEMPTS` | `3` | Attempts per task; each may include one repair call |
| `RETRY_BASE_DELAY`, `RETRY_MAX_DELAY` | `2s`, `8s` | Backoff before attempts 2, 3, …: doubling from the base, capped, with full jitter |
| `WORKER_VERSION` | `dev` | Reported in DLQ headers |
| `FAKE_SEED`, `FAKE_LATENCY`, `FAKE_LATENCY_JITTER`, `FAKE_FAILURE_RATE`, `FAKE_INVALID_JSON_RATE` | `1`, `200ms`, `0`, `0`, `0` | Fake provider behaviour; outcomes are reproducible for a given seed, and each attempt rolls separately. Invalid JSON is truncated output, which exercises repair. The rates take one value per fake in the chain (`1,0`: the primary is down), or one for all. |

### 4. Validate the contracts

```sh
cd contracts
npm ci
npm run validate
```

### 5. Run the web client

Against the containers below (with the e2e issuer, which the dev server uses for dev sign-in):

```sh
cd web
npm ci
npm run dev        # http://localhost:5173
```

See [`web/README.md`](web/README.md) for dev sign-in, Auth0 and how SSE auth and reconnects work.

### Run everything in containers

The `apps` profile builds and starts the API and the worker alongside the infrastructure, after `kafka-init` has created the topics. Both images build from the repo root (`docker build -f worker/Dockerfile .`), so they carry the schemas from `contracts/`. The API and the worker talk only through Kafka. The worker uses the fake provider unless `LLM_PROVIDER=gemini` and `GEMINI_API_KEY` are set (for example in a git-ignored `deploy/compose/.env`). The worker's rate limiter (on Redis) keeps real-provider calls under each model's per-minute limit. `FAKE_LATENCY` (default 200ms) sets how long each fake call takes. Without `AUTH0_*` set in your shell, the API starts with placeholder values: probes work, and authenticated calls return 401.

```sh
docker compose -f deploy/compose/docker-compose.yml --profile apps up -d --build --wait
curl localhost:8080/actuator/health/readiness
curl localhost:8081/readyz
```

### End-to-end test (also runs in CI)

Posts a topic, follows `GET /jobs/{id}/events` until the job finishes, and checks that the events arrive in order with every lesson accounted for. It then reads every `GET /lessons/{id}` (validated against `contracts/llm/lesson-content`) and one `GET /lessons/{id}/pdf`, checks Postgres and the outbox, reconnects to the finished job, and checks access control. All of this runs through the real worker (fake provider). A throwaway key signs the tokens, and a static JWKS container stands in for Auth0, so the API's production JWT validation runs unchanged. Needs `openssl`, `perl`, `jq` and Node (`npm ci` in `contracts/`). CI sets `FAKE_LATENCY=500ms`, so the stream sees lessons finish one by one, and injects faults (`FAKE_FAILURE_RATE=0.2`, `FAKE_INVALID_JSON_RATE=0.3`, `MAX_ATTEMPTS=10`, short backoffs): the test then also checks the worker's metrics show retries or repairs, and the course must still complete.

```sh
deploy/compose/e2e/jwt.sh keys
FAKE_LATENCY=500ms docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
  --profile apps up -d --build --wait
deploy/compose/e2e/run.sh
TOKEN=$(deploy/compose/e2e/jwt.sh token "e2e|me")   # for your own curl calls

# create-topics.sh against the live broker: declared topics, no-op rerun, '_' rejected, partitions only grow
docker compose -f deploy/compose/docker-compose.yml run --rm --no-deps \
  --entrypoint /kafka-setup/test-create-topics.sh kafka-init
```

### Load test (k6)

Not part of PR CI. Run it locally, or with the manual **loadtest** workflow (Actions → loadtest → Run workflow), which prints the same table to the job summary and uploads the results. It refuses to run unless the worker uses the fake provider.

```sh
deploy/compose/e2e/jwt.sh keys
FAKE_LATENCY=1s FAKE_LATENCY_JITTER=500ms FAKE_FAILURE_RATE=0.05 FAKE_INVALID_JSON_RATE=0.05 \
  docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
  -f deploy/compose/docker-compose.loadtest.yml --profile apps up -d --build --wait
loadtest/run.sh                      # VUS=30 HOLD=2m USERS=200 ZIPF_S=1.0 by default
```

`run.sh` mints tokens for `USERS` simulated users, runs k6 in a container on the compose network, then reads `GET /admin/cost-report` for the run's time window. Each iteration posts a topic (Zipf over 50 topics × 6 wording variants), polls `GET /courses/{id}` three times and reads `GET /courses`. `409` (that user already has a generation running) and `429` are expected answers, not errors. The load-test override raises the per-user daily quota and token bucket. Otherwise most requests would be fast `429`s and the run would measure the limiter, not the API. Results go to `loadtest/out/<timestamp>/` (git-ignored). The thresholds (p95 < 1 s for `POST /courses`, < 500 ms for the reads, < 1% errors) catch regressions. They are not an SLO.

The numbers in [Results](#results) come from one laptop run with the stack on the same machine. On a shared CI runner expect them to be higher and noisier. PLAN.md asks for the load generator off the box under test, which only matters once there is a deployed box (M5).

### Kubernetes (k3d)

The same manifests as the VM, on a local k3d cluster: Postgres, Kafka (KRaft), Redis, the `kafka-init` Job, two API replicas, two workers, the web app, Traefik ingress, Prometheus and Grafana. Needs `k3d`, `kubectl`, `jq`, `openssl`, `perl`, Node (`npm ci` in `contracts/`) and about 7 GB of Docker memory; stop the compose stack first.

```sh
deploy/k8s/local/up.sh     # cluster, build + import images, deploy, wait for every rollout
deploy/k8s/e2e.sh          # the compose e2e through the ingress, plus the deployment's own checks
open http://localhost:8088/                                   # web app; /api/... goes to the API
kubectl -n ttl port-forward svc/grafana 3000                  # Grafana (admin / admin locally)
kubectl -n ttl port-forward svc/prometheus 9090
deploy/k8s/local/down.sh   # delete the cluster
```

- **One origin.** The ingress sends `/api/...` to the API (prefix stripped, as the Vite proxy does) and everything else to the web app, so the browser never makes a cross-origin call and the API has no CORS.
- **Probes** as in PLAN.md: API startup (60 s), liveness (`livenessState`) and readiness (`readinessState` + `db`, not Redis); worker `/healthz` and `/readyz`. The API serves actuator on a separate management port (8081) that the ingress never routes to, so `/actuator/prometheus` is reachable only inside the cluster.
- **Topics first.** The `kafka-init` Job runs `create-topics.sh` from a ConfigMap built from `deploy/kafka/topics.txt`; the API and worker wait for every declared topic in an init container. `deploy.sh` deletes the Job before each apply so it runs again on every deploy.
- **SSE across replicas.** The replica that commits a change publishes `job:{id}` on Redis; every replica forwards other replicas' events to its own streams. `e2e.sh` fails unless a replica received events from the other one.
- **Memory.** Every container's memory request equals its limit and none has a CPU limit (CI checks this).
- The local overlay uses the e2e token issuer instead of Auth0, so the web app's sign-in is not configured there: the page says so, and the API is driven by `e2e.sh` or curl with `jwt.sh` tokens (`TOKEN=$(deploy/compose/e2e/jwt.sh token "e2e|me")`, then `curl -H "Authorization: Bearer $TOKEN" localhost:8088/api/courses`).

The OCI overlay (`deploy/k8s/overlays/oci`) and the Terraform in `deploy/terraform/oci` are written but not applied: the VM, the Cloudflare Tunnel and the deploy job are Milestone 5 part B.

### Stop

```sh
docker compose -f deploy/compose/docker-compose.yml --profile apps down       # keep data
docker compose -f deploy/compose/docker-compose.yml --profile apps down -v    # also delete volumes
```

## Without local toolchains

```sh
# API: build without tests (the tests need Docker for Testcontainers)
docker run --rm -v "$PWD/api":/src -v ttl-gradle-cache:/root/.gradle -w /src \
  eclipse-temurin:21-jdk-noble ./gradlew --no-daemon spotlessCheck assemble

# Worker: tests and lint
# (the repo root is mounted because worker tests read ../contracts)
docker run --rm -v "$PWD":/src -w /src/worker golang:1.27.4 go test -race ./...
docker run --rm -v "$PWD":/src -w /src/worker golangci/golangci-lint:v2.15.0 golangci-lint run ./...
```

## CI

`.github/workflows/ci.yml` runs on pushes to `main` and on pull requests:

- **api:** `./gradlew check` on JDK 21.
- **worker:** golangci-lint and `go test -race`.
- **contracts:** fixture validation.
- **web:** eslint, `tsc`, vitest and a production build.
- **compose:** brings up the full stack (with the e2e issuer) and fails unless every container reports healthy and `kafka-init` succeeded. It then checks `create-topics.sh` against the broker and runs the end-to-end test above.
- **chaos:** the same stack with a second worker; runs `chaos/kill-worker.sh` (SIGKILL workers mid-generation, zero lost jobs) and `chaos/provider-outage.sh` (primary fails every call, the secondary carries the course).
- **terraform:** `terraform fmt -check` and `validate` (no credentials, nothing applied), then `check-guardrails.sh`, which fails on any instance shape other than the literal `VM.Standard.A1.Flex` or any load balancer, and its own test proving it does.
- **k8s:** builds both overlays, checks every container's memory request equals its limit with no CPU limit, brings the stack up on k3d with `deploy/k8s/local/up.sh` and runs `deploy/k8s/e2e.sh` through the ingress.

`.github/workflows/deploy.yml` builds the api, worker and web images for amd64 and arm64 on native runners, on every PR. On a push to `main` it pushes them to GHCR by digest and merges each into one multi-arch manifest tagged `main` and `sha-<commit>`. The packages are public (the first push from `main` already was), so the VM pulls them without credentials: `docker pull ghcr.io/sourav108/text-to-learn-api:main` works logged out.

`.github/workflows/loadtest.yml` is manual only (`workflow_dispatch`): the k6 run above.

## How this was built

`PLAN.md` is the design; `PLAN-REVIEW.md` is a review of that plan whose changes were folded in before building. Work went one milestone part per branch and PR, and a PR merges only when every CI job is green, compose and chaos included.
