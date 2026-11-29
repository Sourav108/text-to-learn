#!/usr/bin/env bash
# End-to-end test against the running compose stack (apps profile + e2e override):
# POST /courses through the API to the real Go worker (fake provider), then check the
# course is stored and every lesson is served with contract-valid content.
#
# Needs curl, jq, node (with `npm ci` done in contracts/) and the keys from `jwt.sh keys`.
set -euo pipefail

E2E="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$E2E/../../.." && pwd)"
API="${API_URL:-http://localhost:8080}"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/docker-compose.yml" -f "$ROOT/deploy/compose/docker-compose.e2e.yml" --profile apps)
OUT="$(mktemp -d)"
trap 'rm -rf "$OUT"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "--- $*"; }

# call METHOD PATH TOKEN [BODY] [IDEMPOTENCY_KEY] -> body in $OUT/body, status echoed
call() {
  local args=(-sS -o "$OUT/body" -w '%{http_code}' -X "$1" "$API$2")
  [[ -n "${3:-}" ]] && args+=(-H "Authorization: Bearer $3")
  [[ -n "${4:-}" ]] && args+=(-H 'Content-Type: application/json' --data "$4")
  [[ -n "${5:-}" ]] && args+=(-H "Idempotency-Key: $5")
  curl "${args[@]}"
}
expect() { # expect STATUS METHOD PATH TOKEN [BODY] [KEY]
  local want=$1; shift
  local got; got=$(call "$@")
  [[ "$got" == "$want" ]] || fail "$1 $2: HTTP $got, want $want: $(head -c 500 "$OUT/body")"
}

run_id="$(date +%s)-$RANDOM"
alice=$("$E2E/jwt.sh" token "e2e|alice-$run_id")
bob=$("$E2E/jwt.sh" token "e2e|bob-$run_id")
topic="Kafka consumer groups e2e $run_id"

step "auth: anonymous and wrongly signed requests are rejected"
expect 401 GET /courses/00000000-0000-0000-0000-000000000000 ""
expect 401 GET /courses/00000000-0000-0000-0000-000000000000 "${alice%.*}.AAAA"

step "POST /courses: '$topic'"
start=$(date +%s)
expect 202 POST /courses "$alice" "$(jq -cn --arg t "$topic" '{topic: $t}')" "e2e-$run_id"
job_id=$(jq -er .jobId "$OUT/body")
course_id=$(jq -er .courseId "$OUT/body")
[[ "$(jq -r .deduplicated "$OUT/body")" == false ]] || fail "new topic was deduplicated"
echo "job=$job_id course=$course_id ($(( $(date +%s) - start ))s)"

step "GET /jobs/{id}: COMPLETED"
expect 200 GET "/jobs/$job_id" "$alice"
jq -e '.status == "COMPLETED" and .error == null and .totalLessons > 0 and .doneLessons == .totalLessons' "$OUT/body" >/dev/null \
  || fail "job not completed: $(cat "$OUT/body")"
total=$(jq -r .totalLessons "$OUT/body")

step "GET /courses/{id}: READY, shape within the configured bounds"
expect 200 GET "/courses/$course_id" "$alice"
cp "$OUT/body" "$OUT/course.json"
jq -e --argjson total "$total" '
  .status == "READY"
  and (.modules | length) >= 3 and (.modules | length) <= 6
  and all(.modules[]; (.lessons | length) >= 3 and (.lessons | length) <= 5)
  and ([.modules[].lessons[]] | length) == $total
  and all(.modules[].lessons[]; .status == "SUCCEEDED")
  and (.description | test("stub generator") | not)' "$OUT/course.json" >/dev/null \
  || fail "unexpected course: $(cat "$OUT/course.json")"

step "Postgres: course and every lesson's content are stored"
stored=$("${COMPOSE[@]}" exec -T postgres psql -U texttolearn -d texttolearn -tA -c \
  "SELECT c.status || ':' || count(l.*) FROM courses c JOIN lessons l ON l.course_id = c.id
   WHERE c.id = '$course_id' AND l.status = 'SUCCEEDED' AND l.content IS NOT NULL
     AND l.content_schema_version = 1 GROUP BY c.status")
[[ "$stored" == "READY:$total" ]] || fail "stored rows: '$stored', want 'READY:$total'"

step "the real worker generated it (not the API's stub)"
topic_norm=$(echo "$topic" | tr '[:upper:]' '[:lower:]')
"${COMPOSE[@]}" logs worker | grep '"generation succeeded"' | grep -qF "\"topicNorm\":\"$topic_norm\"" \
  || fail "no worker 'generation succeeded' log for topicNorm '$topic_norm'"

step "GET /lessons/{id}: every lesson is served with contract-valid content"
i=0
for lesson_id in $(jq -r '.modules[].lessons[].id' "$OUT/course.json"); do
  expect 200 GET "/lessons/$lesson_id" "$alice"
  jq -e --arg c "$course_id" '
    .courseId == $c and .status == "SUCCEEDED" and .contentSchemaVersion == 1
    and .content.title == .title
    and (.content.blocks | length) > 0
    and (.content.mcqs | length) >= 3
    and all(.content.mcqs[]; .answerIndex < (.options | length))' "$OUT/body" >/dev/null \
    || fail "lesson $lesson_id: $(head -c 800 "$OUT/body")"
  jq .content "$OUT/body" > "$OUT/lesson-$i.json"
  i=$((i + 1))
done
node "$ROOT/contracts/scripts/check.mjs" llm/lesson-content.schema.json "$OUT"/lesson-*.json >/dev/null \
  || node "$ROOT/contracts/scripts/check.mjs" llm/lesson-content.schema.json "$OUT"/lesson-*.json \
  || fail "served lesson content does not match contracts/llm/lesson-content"
echo "$i lessons served and valid; first block of the first lesson:"
jq -r '.blocks[0] | "  [\(.type)] \(.text // "")"' "$OUT/lesson-0.json"

step "access control: bob is not enrolled until he requests the same topic"
first_lesson=$(jq -r '.modules[0].lessons[0].id' "$OUT/course.json")
expect 404 GET "/lessons/$first_lesson" "$bob"
variant="  $(echo "$topic" | tr '[:lower:]' '[:upper:]')! "   # normalises to the same topic
expect 202 POST /courses "$bob" "$(jq -cn --arg t "$variant" '{topic: $t}')" "e2e-bob-$run_id"
jq -e --arg c "$course_id" '.deduplicated == true and .courseId == $c' "$OUT/body" >/dev/null \
  || fail "bob's request did not join the shared course: $(cat "$OUT/body")"
expect 200 GET "/lessons/$first_lesson" "$bob"

echo "PASS: end-to-end course generation through API -> worker (fake provider) -> Postgres -> GET /lessons"
