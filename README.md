# Text-to-Learn

A backend-first AI course generator: Spring Boot API, Go workers, Kafka, Postgres and Redis. The design, decisions and milestones are in [`PLAN.md`](PLAN.md).

**Status: Milestone 1 (part B).**
- The API stores courses in Postgres, validates Auth0 JWTs, and serves `POST /courses`, `GET /courses/{id}`, `GET /lessons/{id}` and `GET /jobs/{id}`.
- Generation is synchronous: the API calls the Go worker's `POST /v1/generate` over HTTP. The worker uses the **fake** provider by default and Gemini when configured, and validates every LLM output against `contracts/`.
- No Kafka yet (Milestone 2).

## Repository layout

| Path | What it is |
|---|---|
| `api/` | Spring Boot 4.2 service (Java 21, Gradle): Flyway schema, Auth0 resource server, course and job endpoints. |
| `worker/` | Go 1.27 service: `POST /v1/generate` with fake and Gemini providers, `/healthz`, `/readyz`. |
| `contracts/` | JSON Schemas for LLM output, Kafka events and the worker HTTP API, with fixtures. See [`contracts/README.md`](contracts/README.md). |
| `deploy/compose/` | Local stack: Postgres 16, Kafka 4.3 (KRaft, single broker), Redis 7. |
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

`--wait` returns once all healthchecks pass.

| Service | Host address | Address from other containers |
|---|---|---|
| Postgres | `localhost:5432` (user, password and database: `texttolearn`) | `postgres:5432` |
| Kafka | `localhost:9092` | `kafka:19092` |
| Redis | `localhost:6379` | `redis:6379` |

### 2. Run the API

The API needs Postgres from step 1 (Flyway migrates it on startup), the worker from step 3 at `WORKER_URL` (default `http://localhost:8081`), and two Auth0 settings:

```sh
cd api
export AUTH0_ISSUER_URI=https://<tenant>.auth0.com/   # trailing slash
export AUTH0_AUDIENCE=<your Auth0 API identifier>
./gradlew bootRun                    # http://localhost:8080/actuator/health
# No worker running? TTL_GENERATOR_MODE=stub ./gradlew bootRun  (offline placeholder courses)
./gradlew check                      # formatting lint (Spotless) + tests (needs Docker)
./gradlew spotlessApply              # fix formatting
```

Tests start their own Postgres with **Testcontainers**, so Docker must be running. They sign JWTs with a locally generated key (the `test` profile), so no Auth0 account is needed. Integration tests use the stub generator; the worker client is tested against an in-process server serving the `contracts/examples/http` fixtures.

| Endpoint | Auth | What it does |
|---|---|---|
| `POST /courses` | Bearer, header `Idempotency-Key` (kept 24h) | Body `{"topic": "..."}`. Returns `202 {jobId, courseId, deduplicated}`. Equivalent topics share one course; a failed course is retried by the next request. |
| `GET /courses/{id}` | Bearer, enrolled users | Course structure, lesson summaries, and `currentJobId` (the job to follow) |
| `GET /lessons/{id}` | Bearer, enrolled users | One lesson with its content (`contracts/llm/lesson-content`) |
| `GET /jobs/{id}` | Bearer, requester or enrolled users | Job status and lesson counts; `error` says why a failed job failed (the worker's error class and message) |
| `GET /actuator/health/{liveness,readiness}` | none | Probes; readiness includes Postgres |

Errors are RFC 9457 problem details (`application/problem+json`).

### 3. Run the worker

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
| `LLM_PROVIDER` | `fake` | `fake` or `gemini` |
| `GEMINI_API_KEY` | none | Required with `LLM_PROVIDER=gemini`. Use a key whose GCP project has no billing account. |
| `GEMINI_MODEL` | `gemini-flash-lite-latest` | Flash-Lite has the most free-tier headroom (about 15 RPM / 500 requests a day; Flash about 5 RPM / 20 a day; Pro none). **Verify on the AI Studio rate limit page.** Set a concrete ID to pin a version; `usage.calls[].model` records the version that answered either way. |
| `GENERATE_TIMEOUT` | `120s` | Budget for one whole course; the API waits `WORKER_READ_TIMEOUT` (150s) |
| `LESSON_CONCURRENCY` | `4` | Lessons generated in parallel (1–12) |
| `FAKE_SEED`, `FAKE_LATENCY`, `FAKE_LATENCY_JITTER`, `FAKE_FAILURE_RATE`, `FAKE_INVALID_JSON_RATE` | `1`, `200ms`, `0`, `0`, `0` | Fake provider behaviour; outcomes are reproducible for a given seed |

Try it directly:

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

The `apps` profile builds and starts the API and the worker alongside the infrastructure. Both images build from the repo root (`docker build -f worker/Dockerfile .`), so the worker image carries the schemas from `contracts/`. The API calls the worker at `http://worker:8081`; the worker uses the fake provider unless `LLM_PROVIDER=gemini` and `GEMINI_API_KEY` are set (for example in a git-ignored `deploy/compose/.env`). Until the rate limiter lands (Milestone 3), use `LESSON_CONCURRENCY=1` with Gemini: a typical course is about 16 calls, and bursting them exceeds Flash-Lite's per-minute limit. Without `AUTH0_*` set in your shell, the API starts with placeholder values: probes work, and authenticated calls return 401.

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
TOKEN=$(deploy/compose/e2e/jwt.sh token "e2e|me")   # for your own curl calls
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
- **compose:** brings up the full stack (with the e2e issuer) and fails unless every container reports healthy. It then has the worker generate a course with the fake provider and runs the end-to-end test above.
