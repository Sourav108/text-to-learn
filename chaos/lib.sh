#!/usr/bin/env bash
# Shared helpers for the chaos tests. Source it; it expects the compose stack (apps profile, e2e
# override for the token issuer, chaos override for worker-2) to be up.
set -euo pipefail

CHAOS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$CHAOS/.." && pwd)"
E2E="$ROOT/deploy/compose/e2e"
API="${API_URL:-http://localhost:8080}"
WORKER_METRICS="${WORKER_METRICS_URL:-http://localhost:8081/metrics}"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/docker-compose.yml"
  -f "$ROOT/deploy/compose/docker-compose.e2e.yml"
  -f "$ROOT/deploy/compose/docker-compose.chaos.yml" --profile apps)

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "--- $*"; }
psql() { "${COMPOSE[@]}" exec -T postgres psql -U texttolearn -d texttolearn -tA -c "$1"; }

# post_course TOKEN TOPIC KEY -> prints the job id
post_course() {
  local body
  body=$(curl -fsS -X POST "$API/courses" -H "Authorization: Bearer $1" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $3" --data "$(jq -cn --arg t "$2" '{topic: $t}')") || fail "POST /courses '$2' failed"
  jq -er .jobId <<<"$body"
}

# sql_list ID... -> 'id1','id2',... for an IN (...) clause
sql_list() { printf "'%s'," "$@" | sed 's/,$//'; }

# running JOB_ID... -> how many of the jobs are not yet terminal
running() {
  psql "SELECT count(*) FROM jobs WHERE id IN ($(sql_list "$@"))
        AND status NOT IN ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED')"
}

# assert_completed JOB_ID...: every job COMPLETED, its course READY, every lesson SUCCEEDED with
# content, the job's counters equal to its lessons, and nothing left QUEUED.
assert_completed() {
  local ids; ids=$(sql_list "$@")
  local bad
  bad=$(psql "SELECT j.id || ' ' || j.status || ' ' || c.status || ' done=' || j.done_lessons
                || ' failed=' || j.failed_lessons || ' total=' || j.total_lessons
              FROM jobs j JOIN courses c ON c.id = j.course_id
              WHERE j.id IN ($ids)
                AND NOT (j.status = 'COMPLETED' AND c.status = 'READY'
                         AND j.done_lessons = j.total_lessons AND j.failed_lessons = 0)")
  [[ -z "$bad" ]] || fail "jobs not COMPLETED with every lesson done:
$bad"
  local lessons
  lessons=$(psql "SELECT count(*) || ':' || count(*) FILTER (WHERE l.status = 'SUCCEEDED' AND l.content IS NOT NULL)
                   || ':' || (SELECT sum(total_lessons) FROM jobs WHERE id IN ($ids))
                 FROM lessons l JOIN jobs j ON j.course_id = l.course_id WHERE j.id IN ($ids)")
  IFS=: read -r all succeeded expected <<<"$lessons"
  [[ "$all" == "$expected" && "$succeeded" == "$expected" ]] \
    || fail "lessons: $all stored, $succeeded SUCCEEDED, $expected expected"
  echo "$# jobs COMPLETED, $expected lessons SUCCEEDED, none lost"
}

# wait_finished DEADLINE_SECONDS JOB_ID...: polls until no job is running.
wait_finished() {
  local deadline=$(( $(date +%s) + $1 )); shift
  while (( $(running "$@") > 0 )); do
    (( $(date +%s) < deadline )) || fail "$(running "$@") of $# jobs still running after the deadline"
    sleep 2
  done
}

# metric PREFIX -> the sum of the series on the worker's /metrics that start with PREFIX (a name
# and the first labels, in Prometheus' alphabetical label order), 0 if there are none.
metric() {
  local body; body=$(curl -fsS "$WORKER_METRICS") || fail "cannot read $WORKER_METRICS"
  awk -v p="$1" 'index($0, p) == 1 {s += $NF} END {print s + 0}' <<<"$body"
}
