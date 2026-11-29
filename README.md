# Text-to-Learn

A backend-first AI course generator: Spring Boot API, Go workers, Kafka, Postgres and Redis. The design, decisions and milestones are in [`PLAN.md`](PLAN.md).

**Status: Milestone 1, part A.**
- The API stores courses in Postgres, validates Auth0 JWTs, and serves `POST /courses`, `GET /courses/{id}` and `GET /jobs/{id}`.
- Generation is synchronous and uses a **stub generator**; the Go worker's LLM code comes in part B.
- No Kafka yet.

## Repository layout

| Path | What it is |
|---|---|
| `api/` | Spring Boot 4.2 service (Java 21, Gradle): Flyway schema, Auth0 resource server, course and job endpoints. |
| `worker/` | Go 1.27 service. Exposes `/healthz` only. |
| `contracts/` | JSON Schemas for LLM output and Kafka events, with fixtures. See [`contracts/README.md`](contracts/README.md). |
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

The API needs Postgres from step 1 (Flyway migrates it on startup) and two Auth0 settings:

```sh
cd api
export AUTH0_ISSUER_URI=https://<tenant>.auth0.com/   # trailing slash
export AUTH0_AUDIENCE=<your Auth0 API identifier>
./gradlew bootRun                    # http://localhost:8080/actuator/health
./gradlew check                      # formatting lint (Spotless) + tests (needs Docker)
./gradlew spotlessApply              # fix formatting
```

Tests start their own Postgres with **Testcontainers**, so Docker must be running. They sign JWTs with a locally generated key (the `test` profile), so no Auth0 account is needed.

| Endpoint | Auth | What it does |
|---|---|---|
| `POST /courses` | Bearer, header `Idempotency-Key` (kept 24h) | Body `{"topic": "..."}`. Returns `202 {jobId, courseId, deduplicated}`. Equivalent topics share one course; a failed course is retried by the next request. |
| `GET /courses/{id}` | Bearer, enrolled users | Course structure, lesson summaries, and `currentJobId` (the job to follow) |
| `GET /jobs/{id}` | Bearer, requester or enrolled users | Job status and lesson counts |
| `GET /actuator/health/{liveness,readiness}` | none | Probes; readiness includes Postgres |

Errors are RFC 9457 problem details (`application/problem+json`).

### 3. Run the worker

```sh
cd worker
go run ./cmd/worker                  # http://localhost:8081/healthz  (PORT env overrides)
go test -race ./...
golangci-lint run ./...              # needs golangci-lint v2
```

### 4. Validate the contracts

```sh
cd contracts
npm ci
npm run validate
```

### Run everything in containers

The `apps` profile builds and starts the API and the worker alongside the infrastructure. Without `AUTH0_*` set in your shell, the API starts with placeholder values: probes work, and authenticated calls return 401.

```sh
docker compose -f deploy/compose/docker-compose.yml --profile apps up -d --build --wait
curl localhost:8080/actuator/health
curl localhost:8081/healthz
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
docker run --rm -v "$PWD/worker":/src -w /src golang:1.27.4 go test -race ./...
docker run --rm -v "$PWD/worker":/src -w /src golangci/golangci-lint:v2.15.0 golangci-lint run ./...
```

## CI

`.github/workflows/ci.yml` runs on pushes to `main` and on pull requests:

- **api:** `./gradlew check` on JDK 21.
- **worker:** golangci-lint and `go test -race`.
- **contracts:** fixture validation.
- **compose:** brings up the full stack with the `apps` profile and fails unless every container reports healthy.
