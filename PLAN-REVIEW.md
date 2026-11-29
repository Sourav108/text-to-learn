# PLAN.md Review: Concrete Changes

Review of `PLAN.md` against its "Brief for Claude Code". Each item names the PLAN.md section it changes and gives the new text or decision. Nothing here is code. The DDL and JSON below are contracts to agree on before building.

---

## 0. Six findings that change the plan most

1. **OpenAI as the fallback breaks the ₹0 promise.** The OpenAI API has no free tier and needs prepaid credit. Fall back to a second free option instead (see §2).
2. **The Gemini free-tier rate limit, not CPU, sets how fast a course generates.** A full course is up to 31 LLM calls (1 outline plus 6×5 lessons), plus repair calls. At roughly 10 requests per minute that takes about 3 minutes whatever the worker count. The "parallel vs sequential" number and the k6 test both need a **fake LLM provider**, or the numbers measure Google's quota rather than your system.
3. **The YouTube quota allows about 3 courses a day as designed.** `search.list` costs 100 of the 10,000 daily units, so one search per lesson is 3,000 units per course. Search once per module (or less), or drop the API (see §2).
4. **The Vercel frontend cannot call an HTTP API on the VM.** Browsers block HTTP calls from an HTTPS page as mixed content, so the API needs HTTPS. Buying a domain costs money. Use a free Cloudflare Tunnel, or an sslip.io hostname with Let's Encrypt.
5. **Keying `lesson.requested` by course_id would kill parallelism.** All lessons of a course would land on one partition and one consumer. Key it by `lesson_id`.
6. **API→Kafka is a dual write.** If the job row commits and the Kafka publish fails, the job is lost. Use a transactional outbox, or "zero lost jobs" cannot be claimed.

---

## 1. Fit on 2 OCPU / 12 GB (Ampere A1, arm64)

**Verdict:** memory fits with room to spare. CPU is the tight resource during JVM startup and Prometheus compaction, but steady-state load is light because workers mostly wait on network I/O.

**Add to PLAN.md under "Zero-Cost Hosting", a new "Resource Budget" table:**

| Component | Replicas | Memory request = limit | CPU request | Key settings |
|---|---|---|---|---|
| OS + k3s (server, containerd, CoreDNS, Traefik, metrics-server) | – | ~1.5 GB reserved | 300m | `--kube-reserved`, `--system-reserved` set in k3s config |
| Kafka (KRaft, 1 broker) | 1 | 1.5 GB | 300m | `KAFKA_HEAP_OPTS=-Xms512m -Xmx768m`; RF=1, `min.insync.replicas=1` |
| PostgreSQL 16 | 1 | 1 GB | 250m | `shared_buffers=256MB`, `work_mem=8MB`, `max_connections=50` |
| Redis 7 | 1 | 384 MB | 50m | `maxmemory 256mb`, `maxmemory-policy volatile-lru` (only TTL'd cache keys can be evicted, never rate-limit or job keys) |
| API (Spring Boot, Java 21) | 1 | 1 GB | 300m | `-XX:MaxRAMPercentage=65`, virtual threads on, startupProbe allows 60s |
| Worker (Go) | 2 | 256 MB each | 100m each | `GOMEMLIMIT=200MiB` |
| Prometheus | 1 | 768 MB | 150m | 7-day retention, 30s scrape interval |
| Grafana | 1 | 256 MB | 50m | |
| OTel Collector + Tempo (monolithic) | 1+1 | 256 MB + 512 MB | 100m | Tempo stores traces on local disk, 3-day retention |
| **Total** | | **≈ 7.9 GB** | **≈ 1.75 cores** | ≈ 4 GB left for page cache and spikes |

Rules to add:
- Set a **memory request equal to the limit** for every pod (Guaranteed QoS for stateful ones). Set **no CPU limits**: CFS throttling hurts the JVM and Kafka, so rely on CPU requests only.
- All images must be **multi-arch, including arm64**. In Go, use **franz-go** (pure Go) rather than confluent-kafka-go (needs cgo and librdkafka, painful on arm64).
- **Run k6 from your laptop or a GitHub Actions runner, never on the VM**, or the load generator competes for the same 2 cores and the p95 figure is wrong.
- Put all PersistentVolumes (Kafka, Postgres, Prometheus, Tempo) on a block volume through the k3s `local-path` provisioner. Total block storage of 200 GB **includes the boot volume** (~47 GB by default).

---

## 2. Things that could create a charge (or silently break the ₹0 promise)

**Replace the "Zero-Cost Hosting" table with this version (adds rows and notes):**

| Part | Where | Free limit / risk / mitigation |
|---|---|---|
| React frontend | Vercel Hobby | No card. Non-commercial use only. No charge risk. Set CORS on the API to the Vercel domain only. |
| Public HTTPS for API | **Cloudflare Tunnel (free)** | Avoids buying a domain and opening ports 80/443. Cloudflare drops idle connections after ~100s, so SSE must send a heartbeat every 15s. |
| API, workers, Kafka, Postgres, Redis | OCI Always Free, 1× A1 VM, k3s | **Charge risks:** (a) upgrading to Pay As You Go; (b) Terraform creating a non-A1 shape, a paid block volume size, or an OCI Load Balancer; (c) installing the OCI cloud-controller-manager, which turns `type: LoadBalancer` Services into real OCI LBs. **Mitigation:** Terraform pins `VM.Standard.A1.Flex` with `ocpus=2` and `memory_in_gbs=12`, a CI check fails on any other shape, and only ClusterIP/NodePort plus the tunnel are used. |
| LLM (primary) | Gemini via AI Studio, key from a Google Cloud project **with no billing account linked** | Linking billing to that project silently moves the key to paid tier. Free-tier prompts may be used by Google for training, so never put user PII in prompts. |
| LLM (fallback) | **Second Gemini model with its own quota (e.g. a Flash-Lite variant)**, plus an OpenAI-compatible adapter pointed at a free tier (Groq or OpenRouter `:free` models) | Replaces OpenAI. The adapter keeps the "multi-provider" story while staying at ₹0. |
| Videos | YouTube Data API v3 | No billing, so no charge risk, but 10,000 units/day and `search.list` costs 100. **One search per module, cached durably in Postgres** (Redis can evict). On `quotaExceeded` (HTTP 403), skip videos and emit a YouTube search link instead. |
| Auth | Auth0 free plan | Missing from the original table. No card needed. |
| Container registry | **GHCR, public images** | Private packages count against a small free storage quota. Public repo + public images = free. |
| CI/CD | GitHub Actions, **public repo** | Public repos get free minutes and free native **arm64 runners** (`ubuntu-24.04-arm`). Use them, because QEMU arm64 builds are slow. **Do not use a self-hosted runner on the VM**: on a public repo, fork PRs could run code on your box. |

**Replace the Guardrails line with:**
> Guardrails: never upgrade OCI to Pay As You Go; set an OCI budget alert at ₹1; Terraform pins the A1 shape and a CI check rejects any other; no OCI Load Balancer or cloud-controller-manager; the Gemini key's GCP project has no billing account; every pod has a memory limit; nightly `pg_dump` to OCI Object Storage (20 GB free); the VM is rebuildable from Terraform + cloud-init in under 30 minutes.

**Why the "keep the VM busy" guardrail is dropped:** as I understand Oracle's idle-reclaim policy, a VM counts as idle only if CPU, network **and** memory (A1) all stay under 20% at the 95th percentile for 7 days. This stack holds about 65% of memory, so it does not qualify. Burning CPU on purpose to dodge reclaim is fragile and against the spirit of the free tier. Being able to rebuild quickly is the real defence. Check the current policy in the OCI docs before relying on this.

**Also verify** the "2 OCPU / 12 GB since June 2026" figure in your OCI console before sizing Terraform; I can't confirm it independently.

---

## 3. Reliability gaps and the fixes

### 3.1 Job and lesson state machines (add a new PLAN.md section "State Machines")

```
Job:    QUEUED ─▶ OUTLINING ─▶ GENERATING ─▶ COMPLETED
           │           │            ├───────▶ PARTIAL   (≥1 lesson FAILED, rest SUCCEEDED)
           │           └──────────▶ FAILED   (outline failed after retries)
           └──────────────────────▶ CANCELLED (user cancel, any non-terminal state)

Lesson: PENDING ─▶ QUEUED ─▶ SUCCEEDED
                      ├────▶ FAILED ─(regenerate)─▶ QUEUED
                      └────▶ QUEUED (sweeper re-enqueue after timeout)
SUCCEEDED ─(regenerate)─▶ QUEUED   (old content kept in lesson_revisions)
```

Rules:
- **The API is the only writer of state.** Workers never touch Postgres: they read Kafka, call the LLM and publish results. One service owns the schema (Flyway in `api/`), and the state machine lives in one place.
- Every transition is a **conditional UPDATE** (`... WHERE id = ? AND status = 'QUEUED'`). If 0 rows change, the event was a duplicate and is ignored. Job counters (`done_lessons`, `failed_lessons`) are incremented **in the same transaction, only when a row changed**, so redelivery never double-counts.
- **Sweeper** (scheduled every 60s in the API): lessons in `QUEUED` longer than 10 minutes are re-enqueued, up to `max_attempts`, and after that marked `FAILED`. Jobs in a non-terminal state for over 30 minutes are finalised. The sweeper is what backs the "zero lost jobs" claim.
- **Outline step is missing in the plan.** Add it: `course.requested` → worker generates outline → `course.outlined` → API inserts modules and lessons, then fans out `lesson.requested` through the outbox.
- `POST /lessons/{id}/regenerate` must also be **async**: return `202 { jobId }` with `kind = LESSON_REGEN`.
- Add `POST /jobs/{id}/cancel` (sets CANCELLED; workers drop lessons whose job is cancelled, checked via a Redis key `job:{id}:cancelled`).

### 3.2 Idempotency
- **HTTP:** `Idempotency-Key` header on `POST /courses` and `POST /lessons/{id}/regenerate`. Enforce with a unique `(user_id, idempotency_key)` on `jobs`. The same key with the same body returns the original `202`. The same key with a different body returns `422`.
- **Producer:** franz-go and the Java client both enable idempotent producers. Publishing goes through the **transactional outbox**: job, lesson and outbox rows are inserted in one transaction, and a relay (`@Scheduled`, `SELECT ... FOR UPDATE SKIP LOCKED`, publish, then set `published_at`) sends them. Use a polling relay, not Debezium, which would not fit the memory budget.
- **Consumers:** delivery is at-least-once. API consumers dedupe through the conditional updates above. Workers take a Redis lock `SET lesson:{id}:lock NX EX 300` before calling the LLM, so a redelivered message does not burn a second LLM call while the first is still running.
- **In-flight dedupe of identical requests (singleflight):** on `POST /courses`, run `SET inflight:{topic_norm}:{prompt_version} {jobId} NX EX 900`. If the key is taken, attach the new user to the same generation (clone the course when it finishes).

### 3.3 Retries and backpressure
- Sort errors into **retryable** (timeout, 5xx, 429, invalid JSON) and **terminal** (400, safety block, schema still invalid after repair, daily quota exhausted on every provider).
- **Do not retry 429s blindly.** Workers take a token from a **global provider rate limiter in Redis** (shared by all worker pods, sized to the free-tier RPM) *before* each call. The per-user token bucket at the API protects fairness; the global limiter protects the quota. Honour `Retry-After`.
- In-process retry: at most 3 attempts, exponential backoff of 2s/4s/8s with full jitter. After that, publish to the DLQ.
- **Validation pipeline, with at most 3 LLM calls per lesson:** (1) Gemini structured output (`responseMimeType: application/json` + `responseSchema`); (2) validate against the JSON Schema plus semantic checks (MCQ `answerIndex` in range, 3–5 lessons per module, no empty blocks); (3) local cleanup (strip code fences); (4) one **repair** call that sends the validator errors back to the model; (5) one full regenerate; (6) DLQ.
- **Offsets:** turn off auto-commit and commit a record only after its result is published. A `kill -9` then means redelivery, never a lost lesson.
- **Shutdown:** on SIGTERM, finish the in-flight lesson (`terminationGracePeriodSeconds: 90`), then leave the group. Lower the consumer session timeout to about 15s so partitions move quickly after a hard kill.
- **Circuit breaker** sits in the **Go worker** (`sony/gobreaker`), one per provider and model, because after M1 the API never calls the LLM. A daily-quota exhaustion (`RESOURCE_EXHAUSTED` with a per-day quota) opens the breaker until the quota resets, and traffic moves to the fallback model.

### 3.4 DLQ handling
- Topics: `course.requested.dlq` and `lesson.requested.dlq`, with 30-day retention.
- A DLQ record carries the original payload plus headers: `error_class`, `error_message`, `attempts`, `first_failed_at`, `worker_version`, `traceparent`.
- On terminal failure the worker publishes to the DLQ **and** sends `lesson.completed` with `status=FAILED`, so the job can still finish as `PARTIAL`. The UI offers "Regenerate" on failed lessons.
- `POST /admin/dlq/replay?jobId=` re-drives a job's DLQ records. Add a Grafana panel and alert for DLQ depth > 0.

### 3.5 SSE: reconnects, auth, proxies
- **Auth gap:** the browser's native `EventSource` cannot send an `Authorization` header. Either use `@microsoft/fetch-event-source` on the client, or issue a 60-second signed stream token (`POST /jobs/{id}/stream-token`) passed as `?token=`. The first option is cleaner.
- **Reconnect model:** the first event on every connection is a **`snapshot`** built from Postgres (job status, counts, per-lesson status), followed by deltas (`lesson.completed`, `lesson.failed`, `job.status`). A reconnecting client never depends on replay, so `Last-Event-ID` is optional (send event ids anyway). If the job is already terminal, send the snapshot followed by `job.finished` and close.
- Send `retry: 3000`, a `: ping` comment every 15s, and the headers `X-Accel-Buffering: no` and `Cache-Control: no-cache`. Set an explicit `SseEmitter` timeout (30 min) and turn on virtual threads so idle streams don't hold platform threads.
- **Multiple API replicas:** a Kafka consumer group gives each event to one replica only, but the client may be connected to another. The consuming replica writes to Postgres, then `PUBLISH job:{id}` on Redis. Every replica subscribes and forwards to its own connected clients.
- Add **`GET /jobs/{id}`** (JSON polling) as the fallback and for tests.

### 3.6 Other gaps
- Limit active jobs to **1 per user** and courses to **5 per user per day**. This protects the free LLM quota more than the token bucket does.
- Cap the topic at 200 characters, insert it into the prompt as quoted data rather than instructions, and reject it on a moderation or safety block.
- The cache key must include `prompt_version` and `model`, not just the normalised topic, or changing a prompt serves stale courses. Postgres is the source of truth; Redis is only the hot layer. A completed course for the same `(topic_norm, prompt_version)` gets **cloned** (`source_course_id`), and that clone is what counts as a cache hit.
- "Cost" on a free tier is ₹0, so record token counts and compute an **equivalent cost** from a `model_prices` config at Gemini paid list price. Label it that way in the README.

---

## 4. Repo layout and build order

**Add to PLAN.md, new section "Repo Layout":**

```
text-to-learn/
├── contracts/                 # single source of truth, validated in CI
│   ├── events/                #   JSON Schema per Kafka event (+ envelope)
│   ├── llm/                   #   course-outline.schema.json, lesson-content.schema.json
│   └── examples/              #   golden fixtures used by api + worker tests
├── api/                       # Spring Boot 3, Java 21, Gradle
│   └── src/main/java/.../{course,job,lesson,outbox,sse,ratelimit,auth,pdf,admin}
│       src/main/resources/db/migration   # Flyway
├── worker/                    # Go
│   ├── cmd/worker/
│   └── internal/{consumer,llm/{gemini,openaicompat,fake},validate,repair,
│                 ratelimit,breaker,youtube,telemetry}
├── web/                       # React + Vite + TS, minimal
├── deploy/
│   ├── compose/               # local dev: postgres, kafka, redis, (otel) — same versions as prod
│   ├── k8s/base + overlays/oci   # kustomize
│   ├── terraform/oci/         # VCN, A1 instance, block volume, budget alert
│   └── observability/         # prometheus rules, grafana dashboards JSON
├── loadtest/k6/ + chaos/      # k6 scripts, kill-worker script
├── docs/adr/                  # 001-kafka-vs-queue, 002-outbox, 003-api-owns-state, ...
└── .github/workflows/         # per-dir path filters: api.yml, worker.yml, web.yml, deploy.yml
```

`contracts/` is the important addition. Go validates with `santhosh-tekuri/jsonschema` and Java with `networknt/json-schema-validator`, so the LLM schema and event schemas cannot drift between the two languages.

**Deploy path:** Actions builds native arm64 images, pushes them to GHCR, then a `deploy` job (main branch only, GitHub Environment with required approval) connects over SSH through the Cloudflare tunnel and runs `kubectl apply -k`. Do not expose the k3s API (6443) to the internet. Do not run Argo CD, which costs ~500 MB.

**Replace "Milestones" with:**

0. **Skeleton (½ day):** monorepo, `deploy/compose`, `contracts/` schemas with fixtures, CI running lint and tests for api and worker.
1. **Thin end to end, sync:** Flyway schema, `POST /courses`, Auth0 resource server. **The LLM client lives in Go from day one**: the API calls the worker over internal HTTP synchronously, with Gemini structured output for the outline and lessons. *(The original plan's M1 put the LLM call in Java, which would then be rewritten in Go in M2.)*
2. **Async:** Kafka topics, outbox relay, job and lesson state machines, `course.outlined` step, `lesson_id` keying, SSE with snapshot + deltas, `GET /jobs/{id}`, **fake LLM provider** (configurable latency, error rate and invalid-JSON rate).
3. **Reliability:** validation and repair pipeline, retries with jitter, global provider limiter, breaker, Gemini-model fallback, DLQ + replay, sweeper, graceful shutdown. **Kill-worker chaos test runs in CI here**, not at the end.
4. **Cost controls:** course cloning cache, singleflight, per-user bucket + daily quota (Bucket4j on Redis), `llm_calls` accounting, equivalent-cost report.
5. **Deploy early:** Terraform + k3s + Cloudflare Tunnel + CI/CD + Prometheus/Grafana/OTel. *(Moved ahead of the UI, so arm64 and memory problems surface early and observability exists before you need numbers.)*
6. **Product surface + numbers:** minimal React UI, YouTube per module, PDF, k6 run, README with diagram and measured results.

**Replace "Measurable Outcomes" with:**
- Course generation time, parallel vs sequential, **measured with the fake provider replaying recorded real Gemini latencies**; also report the real free-tier number and explain that RPM is the bound.
- Cache hit rate and tokens saved (priced at Gemini list price) per 100 requests, **with the topic mix drawn from a stated distribution** (e.g. Zipf over 50 topics), so the hit rate isn't whatever the test set made it.
- JSON validity on first try vs after repair, **reported separately for syntax and semantic checks**. With structured output, syntax failures will be near zero, so the semantic rate is the interesting one.
- p95 latency of `POST /courses` and `GET /courses/{id}` under k6 (run off-box), and **zero lost jobs**, defined as: kill a worker pod with `kill -9` every 30s during a 200-course run, and every job still reaches a terminal state within 15 minutes with lesson counts matching.

---

## 5. Postgres schema and Kafka contracts

### 5.1 Schema (add as PLAN.md section "Data Model")

Use `text` + `CHECK` constraints instead of Postgres enums, which are easier to migrate. IDs are UUIDv7 (time-ordered), generated in the application.

```sql
users        (id uuid PK, auth0_sub text UNIQUE NOT NULL, email text, created_at timestamptz NOT NULL)

courses      (id uuid PK, owner_id uuid FK users, topic text NOT NULL, topic_norm text NOT NULL,
              prompt_version int NOT NULL, title text, description text,
              status text CHECK (status IN ('GENERATING','READY','PARTIAL','FAILED')),
              source_course_id uuid NULL FK courses,          -- set when served by cloning
              created_at, updated_at)
              INDEX (topic_norm, prompt_version) WHERE status = 'READY'

modules      (id uuid PK, course_id uuid FK courses ON DELETE CASCADE, position smallint,
              title text, objectives jsonb, UNIQUE (course_id, position))

lessons      (id uuid PK, module_id uuid FK modules ON DELETE CASCADE, course_id uuid FK courses,
              position smallint, title text,
              status text CHECK (status IN ('PENDING','QUEUED','SUCCEEDED','FAILED')),
              content jsonb NULL, content_schema_version int, revision int NOT NULL DEFAULT 0,
              attempts int NOT NULL DEFAULT 0, last_error text, queued_at timestamptz, updated_at,
              UNIQUE (module_id, position))
              INDEX (course_id, status);  INDEX (status, queued_at) WHERE status = 'QUEUED'  -- sweeper

lesson_revisions (lesson_id uuid FK lessons, revision int, content jsonb, created_at,
              PRIMARY KEY (lesson_id, revision))              -- regenerate history

jobs         (id uuid PK, user_id uuid FK users, course_id uuid FK courses, lesson_id uuid NULL,
              kind text CHECK (kind IN ('COURSE','LESSON_REGEN')),
              status text CHECK (status IN ('QUEUED','OUTLINING','GENERATING','COMPLETED','PARTIAL','FAILED','CANCELLED')),
              idempotency_key text, request_hash text,
              total_lessons int, done_lessons int DEFAULT 0, failed_lessons int DEFAULT 0,
              error text, created_at, started_at, finished_at,
              UNIQUE (user_id, idempotency_key))
              INDEX (user_id, created_at DESC);  INDEX (status) WHERE status IN ('QUEUED','OUTLINING','GENERATING')

outbox       (id bigserial PK, topic text, msg_key text, payload jsonb, headers jsonb,
              created_at timestamptz, published_at timestamptz NULL)
              INDEX (id) WHERE published_at IS NULL

llm_calls    (id bigserial PK, job_id uuid, lesson_id uuid NULL, purpose text  -- OUTLINE|LESSON|REPAIR
              , provider text, model text, prompt_tokens int, completion_tokens int,
              latency_ms int, outcome text  -- OK|INVALID_SYNTAX|INVALID_SEMANTIC|RATE_LIMITED|ERROR|SAFETY
              , created_at)                                    -- written by API from lesson.completed.usage

video_cache  (query_norm text PK, results jsonb, fetched_at timestamptz)   -- durable YouTube cache

model_prices (model text PK, input_per_mtok numeric, output_per_mtok numeric)  -- "equivalent cost"
```

Redis keys: `rl:user:{id}` (token bucket), `rl:provider:{model}` (global limiter), `inflight:{topic_norm}:{pv}`, `lesson:{id}:lock`, `job:{id}:cancelled`, `cache:outline:{topic_norm}:{pv}` (TTL 7d), and pub/sub channel `job:{id}`.

### 5.2 Kafka topics (replace the PLAN.md "Kafka" bullet)

| Topic | Key | Partitions | Producer → Consumer | Retention |
|---|---|---|---|---|
| `course.requested` | course_id | 3 | API (outbox) → worker | 7d |
| `course.outlined` | course_id | 3 | worker → API | 7d |
| `lesson.requested` | **lesson_id** | 12 | API (outbox) → worker | 7d |
| `lesson.completed` | course_id (per-course order for progress) | 6 | worker → API | 7d |
| `course.requested.dlq`, `lesson.requested.dlq` | same as source | 1 | worker → (replay endpoint) | 30d |

Single broker, so RF=1. 12 partitions on `lesson.requested` caps concurrency at 12 in-flight lessons across all workers, which is more than the free-tier RPM can use anyway. Use JSON with schemas in `contracts/events/`, not Avro with Schema Registry (one more JVM, ~512 MB).

**Envelope (every event):**
```json
{
  "eventId": "uuidv7", "type": "lesson.requested", "schemaVersion": 1,
  "occurredAt": "2026-11-29T10:00:00Z", "jobId": "…", "courseId": "…", "attempt": 1,
  "payload": { }
}
```
Put `traceparent` in Kafka headers (W3C/OTel), not in the body.

**Payloads:**
- `course.requested`: `{ topic, topicNorm, promptVersion, constraints: { modules: [3,6], lessonsPerModule: [3,5] }, preferredModel }`
- `course.outlined`: `{ status: OK|FAILED, outline: { title, description, modules: [{ position, title, objectives[], lessons: [{ position, title }] }] }, usage, error? }`
- `lesson.requested`: `{ lessonId, courseTitle, moduleTitle, moduleObjectives[], lessonTitle, siblingLessonTitles[] (avoids overlap), promptVersion, isRegeneration, revision }`
- `lesson.completed`: `{ lessonId, revision, status: SUCCEEDED|FAILED, content?, contentSchemaVersion, videos?: [{ videoId, title }], usage: { calls: [{ purpose, provider, model, promptTokens, completionTokens, latencyMs, outcome }] }, error?: { class, message } }`

Lesson content (~10–30 KB) stays well under Kafka's default 1 MB message limit.

---

## 6. What to cut if time is short

Cut from the top. Everything in "Never cut" is the backend story.

1. Stretch items (TTS, versioning UI, pgvector).
2. **Server-side PDF**: replace with print CSS and the browser's "Save as PDF". This also removes JVM memory spikes.
3. **YouTube API**: have the LLM return a search query and render a `youtube.com/results?search_query=` link. Uses no quota.
4. **Groq/OpenRouter adapter**: keep fallback between two Gemini models only (the interface stays).
5. **Tempo/tracing backend**: keep OTel instrumentation and export to the collector's debug logs. Grafana keeps metrics only.
6. **Terraform**: replace with a documented cloud-init script. Keep k3s.
7. **Auth0**: replace with a dev-issued JWT signed by the API. The per-user limits still work.
8. Frontend polish beyond the three screens.

**Never cut:** outbox, API-owned state machine with conditional updates, idempotent consumers, retries + DLQ + replay, sweeper, fake LLM provider, kill-worker chaos test, Prometheus metrics, the k6 run, and ADRs explaining each choice. These are what an interviewer will probe.

---

## 7. Open decisions for you

- **Kafka vs a lighter broker:** Redpanda (single binary, ~1 GB) or Redis Streams would save memory and ops. Kafka is kept because it's the resume keyword. Write it up as ADR-001 so you can answer "why Kafka for 30 messages?"
- **Course cloning shares one generated course across users.** Fine for a demo, but say so in the README.
