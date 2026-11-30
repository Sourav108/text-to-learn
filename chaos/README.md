# chaos

Chaos tests against the compose stack, run in CI by the `chaos` job. Both need the base compose
file plus the e2e override (token issuer) and the chaos override (a second worker, `worker-2`):

```sh
deploy/compose/e2e/jwt.sh keys
export FAKE_LATENCY=1s CONSUMER_CONCURRENCY=3 RETRY_BASE_DELAY=50ms RETRY_MAX_DELAY=200ms
docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
  -f deploy/compose/docker-compose.chaos.yml --profile apps up -d --build --wait
chaos/kill-worker.sh
chaos/provider-outage.sh
```

- **`kill-worker.sh`**: zero lost jobs. Starts 16 courses and SIGKILLs a worker (alternating the
  two) after 8 s and then every 20 s, five times, each time mid-generation, restarting it. Passes
  only if every job is COMPLETED with every lesson SUCCEEDED and nothing left QUEUED. Kills closer
  together than the consumer session timeout (15 s) plus a rebalance keep the group from settling,
  so the run never finishes: that measures the kill rate, not recovery.
- **`provider-outage.sh`**: recreates the worker with `LLM_PROVIDERS=fake,fake` and
  `FAKE_FAILURE_RATE=1,0` (the primary fails every call). The course must complete, every lesson
  must record `fake/fake-2` as its provider, and the worker's metrics must show the primary's
  breaker open and calls failing over.

PLAN.md's full version (a worker killed every 30 s during a 200-course run at a 5% failure rate)
is the same script with `CHAOS_COURSES=200 CHAOS_KILL_EVERY=30 CHAOS_MAX_KILLS=1000
FAKE_FAILURE_RATE=0.05`; CI runs the scaled-down default to stay within a few minutes.
