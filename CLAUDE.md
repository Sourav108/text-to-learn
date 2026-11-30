# CLAUDE.md

Rules for working in this repo. The design is in `PLAN.md`; how to run things is in `README.md`.

## Architecture

- `api/`: Spring Boot (Java 21). Owns Postgres, the outbox relay, the job and lesson state machines, SSE and every HTTP endpoint.
- `worker/`: Go. A Kafka consumer group that calls LLM providers and publishes results. Redis only for its rate limiter.
- `contracts/`: JSON Schemas for LLM output and Kafka events, with fixtures.
- `web/`: React + Vite client. Talks to the API only.
- `deploy/`: compose stack, `deploy/kafka/topics.txt`, e2e scripts. `chaos/`: chaos tests.
- Flow: `POST /courses` → outbox → `course.requested` → worker → `course.outlined` → API fans out `lesson.requested` → workers → `lesson.completed` → API. Fully async; there is no sync path.

## Rules

1. **The API owns all state.** Every state change is a conditional update in the API, so a duplicate event changes nothing.
2. **The worker never writes to Postgres.** It has no database driver. It reports through Kafka events only.
3. **`contracts/` is the single source of truth** for event and LLM-output shapes. Change the schema and its fixtures first, then the code on both sides. Never define a shape locally that a schema already covers.
4. **Kafka topic names use dots only** (`<entity>.<event>`, e.g. `lesson.completed`), never `_`. Topics are declared only in `deploy/kafka/topics.txt`; applications never create them.
5. **Tests use the fake provider.** No test, CI job or e2e run calls Gemini or Groq.
6. **Never merge without green CI.** Every job, compose and chaos included. Pending is not green.
7. **Stacked PRs: retarget before merging the base.** Point the stacked PR at `main` before `gh pr merge --delete-branch` on its base, or GitHub closes it.
8. **`/api` must be same-origin.** The browser calls `/api/...` and the dev server or ingress routes it to the API. The API has no CORS config; don't add one.

## Checks

| Part | Command |
|---|---|
| api | `cd api && ./gradlew check` (needs Docker) |
| worker | `cd worker && golangci-lint run ./... && go test -race ./...` |
| contracts | `cd contracts && npm ci && npm run validate` |
| web | `cd web && npm ci && npm run check` |
| e2e | see README, "End-to-end test" |

## Agents

`.claude/agents/` holds three subagents: `implementer` (one milestone item, with tests), `reviewer` (read-only review of a diff), `test-runner` (runs the checks, reports only). See README, "How this was built".
