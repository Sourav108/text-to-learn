#!/usr/bin/env bash
# End-to-end check of the Milestone 2 part A async path against the running compose stack:
#
#   POST /courses -> outbox -> relay -> course.requested -> real worker (fake provider)
#   -> course.outlined -> API: modules + QUEUED lessons + one lesson.requested per lesson
#
# The API runs in sync mode by default until part B, so this script recreates it with
# TTL_PIPELINE_MODE=async and puts it back in sync mode on exit. Lessons stay QUEUED:
# nothing consumes lesson.requested until part B.
#
# Needs curl, jq, node (with `npm ci` done in contracts/) and the keys from `jwt.sh keys`.
set -euo pipefail

E2E="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$E2E/../../.." && pwd)"
API="${API_URL:-http://localhost:8080}"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/docker-compose.yml" -f "$ROOT/deploy/compose/docker-compose.e2e.yml" --profile apps)
OUT="$(mktemp -d)"

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "--- $*"; }
psql() { "${COMPOSE[@]}" exec -T postgres psql -U texttolearn -d texttolearn -tA -c "$1"; }

restore_sync() {
  rm -rf "$OUT"
  echo "--- restoring the API to sync mode"
  TTL_PIPELINE_MODE=sync "${COMPOSE[@]}" up -d --wait --no-deps api >/dev/null 2>&1 || true
}
trap restore_sync EXIT

step "recreate the API with TTL_PIPELINE_MODE=async"
TTL_PIPELINE_MODE=async "${COMPOSE[@]}" up -d --wait --no-deps api
"${COMPOSE[@]}" exec -T api printenv TTL_PIPELINE_MODE | grep -qx async || fail "API is not in async mode"

run_id="$(date +%s)-$RANDOM"
token=$("$E2E/jwt.sh" token "e2e|async-$run_id")
topic="Async outline e2e $run_id"

step "POST /courses: '$topic' returns 202 at once"
code=$(curl -sS -o "$OUT/post.json" -w '%{http_code}' -X POST "$API/courses" \
  -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: e2e-async-$run_id" --data "$(jq -cn --arg t "$topic" '{topic: $t}')")
[[ "$code" == 202 ]] || fail "POST /courses: HTTP $code: $(cat "$OUT/post.json")"
job_id=$(jq -er .jobId "$OUT/post.json")
course_id=$(jq -er .courseId "$OUT/post.json")
echo "job=$job_id course=$course_id"

step "GET /jobs/{id}: QUEUED/OUTLINING -> GENERATING once the worker's outline arrives"
seen=()
for _ in $(seq 1 120); do
  curl -fsS -o "$OUT/job.json" -H "Authorization: Bearer $token" "$API/jobs/$job_id"
  status=$(jq -r .status "$OUT/job.json")
  [[ " ${seen[*]-} " == *" $status "* ]] || seen+=("$status")
  [[ "$status" == GENERATING || "$status" == FAILED ]] && break
  sleep 0.5
done
echo "statuses seen: ${seen[*]}"
[[ "$status" == GENERATING ]] || fail "job did not reach GENERATING: $(cat "$OUT/job.json")"
total=$(jq -r .totalLessons "$OUT/job.json")
(( total >= 9 && total <= 30 )) || fail "totalLessons $total outside 9..30"

step "GET /courses/{id}: outline stored, every lesson QUEUED"
curl -fsS -o "$OUT/course.json" -H "Authorization: Bearer $token" "$API/courses/$course_id"
jq -e --argjson total "$total" '
  .status == "GENERATING" and (.title | length) > 0
  and (.modules | length) >= 3 and (.modules | length) <= 6
  and ([.modules[].lessons[]] | length) == $total
  and all(.modules[].lessons[]; .status == "QUEUED")' "$OUT/course.json" >/dev/null \
  || fail "unexpected course: $(cat "$OUT/course.json")"

step "Postgres: one lesson.requested per lesson, published by the relay"
for _ in $(seq 1 40); do
  counts=$(psql "SELECT count(*) || ':' || count(published_at) FROM outbox
                 WHERE topic = 'lesson.requested' AND payload ->> 'jobId' = '$job_id'")
  [[ "$counts" == "$total:$total" ]] && break
  sleep 0.25
done
[[ "$counts" == "$total:$total" ]] || fail "lesson.requested rows (all:published) = $counts, want $total:$total"
keys=$(psql "SELECT count(DISTINCT msg_key) FROM outbox o JOIN lessons l ON l.id::text = o.msg_key
             WHERE o.topic = 'lesson.requested' AND o.payload ->> 'jobId' = '$job_id'
               AND l.course_id = '$course_id' AND l.status = 'QUEUED'")
[[ "$keys" == "$total" ]] || fail "lesson.requested keys matching QUEUED lessons: $keys, want $total"
psql "SELECT payload FROM outbox WHERE topic = 'lesson.requested' AND payload ->> 'jobId' = '$job_id'" \
  | split -l 1 - "$OUT/lesson-requested-"
for f in "$OUT"/lesson-requested-*; do mv "$f" "$f.json"; done
node "$ROOT/contracts/scripts/check.mjs" events/lesson.requested.schema.json "$OUT"/lesson-requested-*.json >/dev/null \
  || fail "lesson.requested events do not match contracts/events/lesson.requested"
echo "$total lesson.requested events published, keyed by lesson id, contract-valid"

step "the real worker produced the outline"
"${COMPOSE[@]}" logs worker | grep '"outline generated"' | grep -qF "\"jobId\":\"$job_id\"" \
  || fail "no worker 'outline generated' log for job $job_id"

echo "PASS: async outline step through API (outbox) -> Kafka -> worker -> Kafka -> API (fan-out)"
