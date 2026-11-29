# Text-to-Learn

A backend-first AI course generator: Spring Boot API, Go workers, Kafka, Postgres and Redis. The design, decisions and milestones are in [`PLAN.md`](PLAN.md).

**Status: Milestone 2 (part A).**
- The API stores courses in Postgres, validates Auth0 JWTs, and serves `POST /courses`, `GET /courses/{id}`, `GET /lessons/{id}` and `GET /jobs/{id}`.
- Kafka topics are declared once in [`deploy/kafka/topics.txt`](deploy/kafka/topics.txt) and created by `create-topics.sh` (the compose `kafka-init` service). Applications never create topics.
- **Async pipeline, up to lesson fan-out** (`TTL_PIPELINE_MODE=async`): `POST /courses` writes `course.requested` to a transactional outbox, a relay publishes it, the Go worker (a Kafka consumer group) generates the outline and publishes `course.outlined`, and the API stores modules and QUEUED lessons and fans out one `lesson.requested` per lesson. Lesson generation, SSE and the switch to async by default come in part B.
- **Sync pipeline (default until part B):** the API calls the worker's dev-only `POST /v1/generate` and waits for the whole course.
- The worker uses the **fake** provider by default and Gemini when configured, and validates every LLM output and every event against `contracts/`.

## Repository layout

| Path | What it is |
|---|---|
| `api/` | Spring Boot 4.2 service (Java 21, Gradle): Flyway schema, Auth0 resource server, course and job endpoints. |
| `worker/` | Go 1.27 service: Kafka consumer group (franz-go) with fake and Gemini providers, `/healthz`, `/readyz`, dev-only `POST /v1/generate`. |
| `contracts/` | JSON Schemas for LLM output, Kafka events and the worker HTTP API, with fixtures. See [`contracts/README.md`](contracts/README.md). |
| `deploy/compose/` | Local stack: Postgres 16, Kafka 4.3 (KRaft, single broker) with the one-shot `kafka-init`, Redis 7. |
| `deploy/kafka/` | `topics.txt` (the single topic declaration), `create-topics.sh` and its test. |
| `web/` | Placeholder for the React frontend (Milestone 6). |
| `chaos/` | Placeholder for the kill-worker test (Milestone 3). |
| `.github/workflows/ci.yml` | Lint + tests for api and worker, contract validation, compose smoke test. |

## Prerequisites

- **Docker** with Compose v2 (Docker Desktop is fine). Required.
- **JDK 17 or newer** to run Gradle. The build compiles with a Java 21 toolchain, which Gradle downloads if you don't have one.
- **Go 1.27** for the worker.
- **Node 22+** for contract validation.

Without a local JDK or Go, use the container commands in [Without local toolchains](#without-local-toolchains).

## Run it locally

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

The API needs Postgres from step 1 (Flyway migrates it on startup) and two Auth0 settings. In sync mode (the default) it also needs the worker from step 3 at `WORKER_URL` (default `http://localhost:8081`, with `DEV_GENERATE_ENDPOINT=true`). In async mode (`TTL_PIPELINE_MODE=async`) it needs Kafka at `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`) instead:

```sh
cd api
export AUTH0_ISSUER_URI=https://<tenant>.auth0.com/   # trailing slash
export AUTH0_AUDIENCE=<your Auth0 API identifier>
./gradlew bootRun                    # http://localhost:8080/actuator/health
# No worker running? TTL_GENERATOR_MODE=stub ./gradlew bootRun  (offline placeholder courses)
./gradlew check                      # formatting lint (Spotless) + tests (needs Docker)
./gradlew spotlessApply              # fix formatting
```

Tests start their own Postgres (and, for the async tests, Kafka with the topics from `topics.txt`) with **Testcontainers**, so Docker must be running. They sign JWTs with a locally generated key (the `test` profile), so no Auth0 account is needed. Sync integration tests use the stub generator; async tests play the worker's part by reading `course.requested` and producing `course.outlined`. The worker client is tested against an in-process server serving the `contracts/examples/http` fixtures.

| Endpoint | Auth | What it does |
|---|---|---|
| `POST /courses` | Bearer, header `Idempotency-Key` (kept 24h) | Body `{"topic": "..."}`. Returns `202 {jobId, courseId, deduplicated}`. Equivalent topics share one course; a failed course is retried by the next request. |
| `GET /courses/{id}` | Bearer, enrolled users | Course structure, lesson summaries, and `currentJobId` (the job to follow) |
| `GET /lessons/{id}` | Bearer, enrolled users | One lesson with its content (`contracts/llm/lesson-content`) |
| `GET /jobs/{id}` | Bearer, requester or enrolled users | Job status and lesson counts; `error` says why a failed job failed (the worker's error class and message) |
| `GET /actuator/health/{liveness,readiness}` | none | Probes; readiness includes Postgres |

Errors are RFC 9457 problem details (`application/problem+json`).

### 3. Run the worker

The worker joins consumer group `ttl-worker` on Kafka from step 1 and consumes `course.requested`. `/readyz` returns 200 once it has joined the group (and 503 before). Its tests run against an in-process Kafka (franz-go's `kfake`), so they need no Docker.

```sh
cd worker
go run ./cmd/worker                  # fake provider; reads ../contracts (CONTRACTS_DIR overrides)
DEV_GENERATE_ENDPOINT=true go run ./cmd/worker   # also serve POST /v1/generate (sync API mode)
go test -race ./...
golangci-lint run ./...              # needs golangci-lint v2
```

| Setting | Default | Meaning |
|---|---|---|
| `PORT` | `8081` | Listen port |
| `CONTRACTS_DIR` | `../contracts` | Schemas; startup fails if any is missing or invalid |
| `LLM_PROVIDER` | `fake` | `fake` or `gemini` |
| `GEMINI_API_KEY` | none | Required with `LLM_PROVIDER=gemini`. Use a key whose GCP project has no billing account. |
| `GEMINI_MODEL` | `gemini-flash-lite-latest` | Flash-Lite has the most free-tier headroom (about 15 RPM / 500 requests a day; Flash about 5 RPM / 20 a day; Pro none). **Verify on the AI Studio rate limit page.** Set a concrete ID to pin a version; `usage.calls[].model` records the version that answered either way. |
| `KAFKA_BROKERS` | `localhost:9092` | Seed brokers, comma-separated |
| `KAFKA_GROUP` | `ttl-worker` | Consumer group |
| `CONSUMER_CONCURRENCY` | `12` (fake), `1` (real providers) | Partitions processed at once; records within a partition are always in order. **Must be 1 with a real provider** until the rate limiter (Milestone 3): one record at a time keeps a course under the free-tier RPM. |
| `GENERATE_TIMEOUT` | `120s` | Budget for one task (an outline) or one whole `/v1/generate` course; the API waits `WORKER_READ_TIMEOUT` (150s) |
| `DEV_GENERATE_ENDPOINT` | `false` | Serve `POST /v1/generate`, a whole-course provider smoke test. Development only; the API's sync mode uses it until part B. |
| `LESSON_CONCURRENCY` | `4` | Lessons generated in parallel by `/v1/generate` (1–12) |
| `WORKER_VERSION` | `dev` | Reported in DLQ headers |
| `FAKE_SEED`, `FAKE_LATENCY`, `FAKE_LATENCY_JITTER`, `FAKE_FAILURE_RATE`, `FAKE_INVALID_JSON_RATE` | `1`, `200ms`, `0`, `0`, `0` | Fake provider behaviour; outcomes are reproducible for a given seed |

Try the dev endpoint directly (with `DEV_GENERATE_ENDPOINT=true`):

```sh
curl -X POST localhost:8081/v1/generate -H 'Content-Type: application/json' \
  --data @../contracts/examples/http/generate-request.valid.json
```

### 4. Validate the contracts

```sh
cd contracts
npm ci
npm run validate
```

### Run everything in containers

The `apps` profile builds and starts the API and the worker alongside the infrastructure, after `kafka-init` has created the topics. Both images build from the repo root (`docker build -f worker/Dockerfile .`), so they carry the schemas from `contracts/`. The API runs in sync mode and calls the worker at `http://worker:8081` (compose sets `DEV_GENERATE_ENDPOINT=true` for that); `TTL_PIPELINE_MODE=async` switches it to the Kafka path. The worker uses the fake provider unless `LLM_PROVIDER=gemini` and `GEMINI_API_KEY` are set (for example in a git-ignored `deploy/compose/.env`). Until the rate limiter lands (Milestone 3), use `LESSON_CONCURRENCY=1` with Gemini in sync mode: a typical course is about 16 calls, and bursting them exceeds Flash-Lite's per-minute limit. The Kafka consumer is held to one record at a time with a real provider. Without `AUTH0_*` set in your shell, the API starts with placeholder values: probes work, and authenticated calls return 401.

```sh
docker compose -f deploy/compose/docker-compose.yml --profile apps up -d --build --wait
curl localhost:8080/actuator/health/readiness
curl localhost:8081/readyz
```

### End-to-end test (also runs in CI)

Drives `POST /courses` through the API to the real worker (fake provider), then checks Postgres and every `GET /lessons/{id}`. A throwaway key signs the tokens, and a static JWKS container stands in for Auth0, so the API's production JWT validation runs unchanged. Needs `openssl`, `perl`, `jq` and Node (`npm ci` in `contracts/`).

```sh
deploy/compose/e2e/jwt.sh keys
docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
  --profile apps up -d --build --wait
deploy/compose/e2e/run.sh
deploy/compose/e2e/run-async-outline.sh             # async path up to fan-out (recreates the API in async mode, then restores it)
TOKEN=$(deploy/compose/e2e/jwt.sh token "e2e|me")   # for your own curl calls

# create-topics.sh against the live broker: declared topics, no-op rerun, '_' rejected, partitions only grow
docker compose -f deploy/compose/docker-compose.yml run --rm --no-deps \
  --entrypoint /kafka-setup/test-create-topics.sh kafka-init
```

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
- **compose:** brings up the full stack (with the e2e issuer) and fails unless every container reports healthy and `kafka-init` succeeded. It then checks `create-topics.sh` against the broker, has the worker's dev endpoint generate a course with the fake provider, and runs both end-to-end tests above.
