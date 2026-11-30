# web

A thin React + Vite + TypeScript client for the API (Milestone 6). It is deliberately small; the backend is the deliverable.

- **Sign-in:** Auth0 with the Google connection when `VITE_AUTH0_*` is set. Without it, the dev server offers **dev sign-in** for the local compose stack (below).
- **Prompt form:** `POST /courses` with one `Idempotency-Key` per topic, so retrying the same topic after a network error replays rather than generating twice. Handles `409` (one active generation per user: links to the running course) and `429` (counts down `Retry-After`).
- **Course list** (`GET /courses`) and **course page** (`GET /courses/{id}`), with live progress from `GET /jobs/{id}/events`.
- **Lesson viewer** (`GET /lessons/{id}`): headings, paragraphs, code with syntax highlighting (highlight.js, loaded only with the viewer), callouts, lists, and MCQs you can answer. All model text is rendered as text, never as HTML.
- **Module videos** on the course page: the API's cached YouTube results for each module, or a YouTube search link when there are none. The YouTube key is the API's; the client never has one.
- **Download PDF** on the lesson page: `GET /lessons/{id}/pdf`, fetched with the bearer token and saved through an object URL (a plain link cannot send the token).
- **Engineering panel** on the course page: the job's state and counters, the SSE connection (reconnects, snapshots, events), and from `GET /jobs/{id}/calls` which provider/model served each lesson, with failed calls, repairs, failovers (provider change), model switches (same provider, e.g. Groq's rotation or a `fake,fake` chain) and redeliveries. Calls are reported with a lesson's result, so a retry shows up once that lesson finishes, not while it runs.
- **PARTIAL and FAILED:** a PARTIAL course shows its failed lessons (regenerate is not built yet). A FAILED course offers "Retry generation", which requests the topic again; the API restarts it.

## Live progress and auth

Native `EventSource` cannot send an `Authorization` header, so the stream uses `@microsoft/fetch-event-source` with its own `fetch`, which asks for a token on **every** (re)connect. A stream that reconnects 20 minutes later sends a current token, and a `401` reconnects once with a forcibly refreshed one. `404` stops for good (job gone or not visible).

The server's first event on every connection is a full `snapshot`, so a reconnect just replaces the client's state; there is no replay. Only `job.finished` ends the stream. Any other close (server shutdown, its 30-minute timeout, a dropped network, the tab going to the background) reconnects with exponential backoff and full jitter (up to 15 s). This is not the library's default: it treats a clean close as the end, so `onclose` throws to force a reconnect.

## Run against the local stack (fake provider)

```sh
# Repo root: a throwaway signing key, then the stack with the e2e issuer the API trusts.
deploy/compose/e2e/jwt.sh keys
FAKE_LATENCY=1s docker compose -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.e2e.yml --profile apps up -d --build --wait

cd web
npm ci
npm run dev        # http://localhost:5173
```

Sign in with any name: each name is a separate user (`dev|<name>`), so two browser profiles can show course dedupe and the per-user `409`. To see retries and failover in the panel, start the stack with faults and a fake chain, for example `LLM_PROVIDERS=fake,fake FAKE_FAILURE_RATE=0.3,0 FAKE_INVALID_JSON_RATE=0.2 MAX_ATTEMPTS=3`.

**Dev sign-in** is a Vite dev-server middleware (`dev/devAuth.ts`): `POST /dev-auth/token` runs `deploy/compose/e2e/jwt.sh token dev|<name>` and returns the token. The private key never reaches the browser, and the middleware is not part of a build. It mints a token for any name, so keep the dev server on localhost (Vite's default).

**API calls** go to `/api/...` on the dev server, which proxies to `http://localhost:8080` (override with `API_PROXY_TARGET`). Same origin means the API needs no CORS configuration and `Retry-After` is readable. A deployment must route `/api` the same way.

## Auth0

Copy `.env.example` to `.env.local` and set `VITE_AUTH0_DOMAIN`, `VITE_AUTH0_CLIENT_ID` and `VITE_AUTH0_AUDIENCE` (equal to the API's `AUTH0_AUDIENCE`). In the Auth0 application (type: Single Page Application), allow `http://localhost:5173` as callback, logout and web origin; enable the `google-oauth2` connection; and enable refresh-token rotation (the client uses rotating refresh tokens kept in memory). A production build without these values shows a configuration error instead of the app.

## Checks

```sh
npm run check      # eslint, tsc (app + node configs), vitest, vite build
```
