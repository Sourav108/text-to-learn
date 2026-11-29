# Text-to-Learn

A backend-first AI course generator: Spring Boot API, Go workers, Kafka, Postgres and Redis. The design, decisions and milestones are in [`PLAN.md`](PLAN.md).

**Status: Milestone 0 (skeleton).** The services start and report health. There is no business logic yet.

## Repository layout

| Path | What it is |
|---|---|
| `api/` | Spring Boot 4.2 service (Java 21, Gradle). Exposes `/actuator/health` only. |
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

```sh
cd api
./gradlew bootRun                    # http://localhost:8080/actuator/health
./gradlew check                      # formatting lint (Spotless) + tests
./gradlew spotlessApply              # fix formatting
```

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

The `apps` profile builds and starts the API and the worker alongside the infrastructure:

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
# API: lint + tests on JDK 21
docker run --rm -v "$PWD/api":/src -v ttl-gradle-cache:/root/.gradle -w /src \
  eclipse-temurin:21-jdk-noble ./gradlew --no-daemon check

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
