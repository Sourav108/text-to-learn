# Demo script: a course generating end to end

A screen capture of about 3 minutes: one topic becomes a course while the engineering panel shows the pipeline at work (retries, repairs, a failover), then dedupe, a lesson, its PDF and a worker killed mid-generation. Everything runs locally on the **fake provider** (dry-run with these exact settings: a 17-lesson course completed in 29 s with a worker killed at 6 s): no API keys, no quota, and the same run every time (`FAKE_SEED`).

## Before recording (once)

1. Docker running, Node 22+. From the repo root:

   ```sh
   deploy/compose/e2e/jwt.sh keys
   ```

2. Start the stack with the settings that make the demo readable. Calls are slow enough to watch, faults are injected, the primary fake fails 30% of calls so the panel shows failovers, and there's a second worker to kill:

   ```sh
   export LLM_PROVIDERS=fake,fake FAKE_LATENCY=1500ms FAKE_LATENCY_JITTER=700ms \
     FAKE_FAILURE_RATE=0.3,0 FAKE_INVALID_JSON_RATE=0.15 MAX_ATTEMPTS=3 \
     RETRY_BASE_DELAY=300ms RETRY_MAX_DELAY=1s CONSUMER_CONCURRENCY=3 FAKE_SEED=7
   docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
     -f deploy/compose/docker-compose.chaos.yml --profile apps up -d --build --wait
   ```

   `CONSUMER_CONCURRENCY=3` per worker (two workers) makes lessons finish a few at a time rather than all at once. A course then takes about 20 to 40 seconds.

3. Start the web client in a second terminal:

   ```sh
   cd web && npm ci && npm run dev
   ```

4. Screen layout: browser window A (normal profile) on the left, at `http://localhost:5173`. Browser window B (a second profile or a private window, for the second user) is ready but hidden. Keep a terminal visible at the bottom for step 7.
5. Pick a topic nobody has asked for yet in this database (a fresh topic is what shows generation; a used one joins the existing course). Write it down, for example `Raft leader election`.
6. Optional: `export YOUTUBE_API_KEY=...` before step 2 to show real module videos. Without it each module shows a "Find videos for this module on YouTube" link, which is also fine to show.

## Recording

| # | Do | Say / show |
|---|---|---|
| 1 | Window A: type `alice`, click **Sign in as dev\|alice**. | Local sign-in mints a real RS256 token. The API runs its production JWT validation. |
| 2 | Type the topic in **What do you want to learn?** and click **Generate course**. | The API answers `202` at once with a job id; generation is asynchronous (outbox → Kafka → Go workers). |
| 3 | The course page opens. Point at the progress bar: *Queued → Writing the outline → Generating lessons: n of N*. | Progress arrives over SSE: a snapshot on connect, then one event per finished lesson. |
| 4 | Point at the **Engineering** panel while lessons complete: failed calls, repairs and **model switches** (`fake/fake-1` → `fake/fake-2`) appear as lessons finish. | Each lesson records which provider and model served it. With two fakes both are provider `fake`, so the panel calls the move a model switch; with `gemini,groq` the same move is a failover. The data comes from `GET /jobs/{id}/calls`. |
| 5 | Mid-generation, switch to window B: sign in as `bob` and request the **same topic in different wording** (e.g. `  RAFT leader election! `). | The topic is normalised and hashed: bob joins alice's course with no new LLM calls (dedupe), and sees the same live progress. |
| 6 | Back to window A. Reload the page once. | The stream reconnects and resumes from a fresh snapshot; nothing is replayed or lost. |
| 7 | In the terminal: `docker kill -s KILL text-to-learn-worker-1` while lessons are still generating, then `docker start text-to-learn-worker-1`. | The other worker takes over its partitions after a rebalance (about 15 s); unfinished lessons are redelivered. The course still completes. This is the chaos test CI runs (16 courses, 5 kills, zero lost). |
| 8 | When the bar reaches the end the course shows **READY**. Open a lesson. | Headings, code with highlighting, callouts, lists, and MCQs you can answer. |
| 9 | Click **Download PDF**. Open the file. | Generated on the server (OpenPDF): content, quiz, answer key on its own page, module videos or a search link. |
| 10 | Back on the course page, scroll to a module's videos (or its YouTube search link). | One YouTube search per module, cached in Postgres. The key stays server-side. Out of quota or with no key, it's a search link, never an error. |

End on the course page with the Engineering panel visible.

## After recording

```sh
docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
  -f deploy/compose/docker-compose.chaos.yml --profile apps down
unset LLM_PROVIDERS FAKE_LATENCY FAKE_LATENCY_JITTER FAKE_FAILURE_RATE FAKE_INVALID_JSON_RATE \
  MAX_ATTEMPTS RETRY_BASE_DELAY RETRY_MAX_DELAY CONSUMER_CONCURRENCY FAKE_SEED
```

Add `-v` to `down` to also delete the database. The next recording then starts with no courses, so any topic generates.

## If something goes wrong

- **The topic joins an existing course instead of generating:** it was used before. Pick another topic, or `down -v` and start again.
- **`409` on Generate:** this user already has a generation running. Wait for it, or sign in as another name.
- **The kill in step 7 shows nothing:** generation finished first. Use a bigger `FAKE_LATENCY` or do the kill earlier, right after the outline appears.
- **No model switch visible:** in the dry run (`FAKE_SEED=7`, `FAKE_FAILURE_RATE=0.3,0`) 4 of 17 lessons were served by `fake-2`. If none are, raise the first rate (e.g. `0.5,0`).
