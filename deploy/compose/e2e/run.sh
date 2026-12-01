#!/usr/bin/env bash
# End-to-end test against the running compose stack (apps profile + e2e override), with the
# real Go worker and the fake LLM provider:
#
#   POST /courses -> outbox -> course.requested -> worker -> course.outlined -> API
#   -> lesson.requested (one per lesson) -> worker -> lesson.completed -> API
#
# The client side is what a browser would do: POST the topic, follow GET /jobs/{id}/events
# (SSE) until the job finishes, then read every lesson. Also checks the stored rows, that
# every served lesson matches contracts/llm/lesson-content, that a reconnect after the end
# gets the final state from its snapshot, and access control.
#
# FAKE_LATENCY (CI: 500ms) controls how long each lesson takes, so the stream sees lessons
# finish one by one. Needs curl, jq, node (with `npm ci` done in contracts/) and the keys
# from `jwt.sh keys`.
#
# E2E_TARGET=k8s runs the same test against the k8s stack (deploy/k8s/local/up.sh), through the
# ingress: API_URL=http://localhost:8088/api. Postgres, worker logs and metrics, and the API's
# management port (not routed by the ingress) are then reached through kubectl.
set -euo pipefail

E2E="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$E2E/../../.." && pwd)"
API="${API_URL:-http://localhost:8080}"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/docker-compose.yml" -f "$ROOT/deploy/compose/docker-compose.e2e.yml" --profile apps)
OUT="$(mktemp -d)"
trap 'rm -rf "$OUT"' EXIT

TARGET="${E2E_TARGET:-compose}"
NS="${E2E_NAMESPACE:-ttl}"

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "--- $*"; }
if [[ "$TARGET" == k8s ]]; then
  psql() { kubectl -n "$NS" exec -i statefulset/postgres -- psql -U texttolearn -d texttolearn -tA -c "$1"; }
  worker_logs() { kubectl -n "$NS" logs -l app.kubernetes.io/name=worker -c worker --tail=-1 --max-log-requests=10; }
  # Every replica's /metrics, through the API server's pod proxy.
  worker_metrics() {
    local pod
    for pod in $(kubectl -n "$NS" get pods -l app.kubernetes.io/name=worker -o name); do
      kubectl get --raw "/api/v1/namespaces/$NS/pods/${pod#pod/}:8081/proxy/metrics"
    done
  }
  api_management() { kubectl get --raw "/api/v1/namespaces/$NS/services/api:management/proxy$1"; }
else
  psql() { "${COMPOSE[@]}" exec -T postgres psql -U texttolearn -d texttolearn -tA -c "$1"; }
  worker_logs() { "${COMPOSE[@]}" logs --no-log-prefix worker; }
  worker_metrics() { curl -fsS http://localhost:8081/metrics; }
  api_management() { curl -fsS "$API$1"; }
fi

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

# sse NAME JOB TOKEN MAX_SECONDS: follow the job's stream until the server closes it.
# Writes $OUT/NAME.raw (the stream), $OUT/NAME.headers and $OUT/NAME.jsonl (one
# {"event", "id", "data"} object per event; comments are dropped).
sse() {
  local name=$1 job=$2 token=$3 max=$4
  curl -sSN --max-time "$max" -D "$OUT/$name.headers" -o "$OUT/$name.raw" \
    -H "Authorization: Bearer $token" -H 'Accept: text/event-stream' "$API/jobs/$job/events" \
    || fail "SSE stream for job $job did not end within ${max}s (curl exit $?)"
  tr -d '\r' < "$OUT/$name.raw" | awk '
    function field(prefix) { v = substr($0, length(prefix) + 1); sub(/^ /, "", v); return v }
    /^event:/ { ev = field("event:") }
    /^id:/    { id = field("id:") }
    /^data:/  { data = field("data:") }
    /^$/      { if (ev != "" || data != "") printf "{\"event\":\"%s\",\"id\":\"%s\",\"data\":%s}\n", ev, id, (data == "" ? "null" : data);
                ev = ""; id = ""; data = "" }
  ' > "$OUT/$name.jsonl"
}

run_id="$(date +%s)-$RANDOM"
alice=$("$E2E/jwt.sh" token "e2e|alice-$run_id")
bob=$("$E2E/jwt.sh" token "e2e|bob-$run_id")
carol=$("$E2E/jwt.sh" token "e2e|carol-$run_id")
topic="Kafka consumer groups e2e $run_id"

step "auth: anonymous and wrongly signed requests are rejected"
expect 401 GET /courses/00000000-0000-0000-0000-000000000000 ""
expect 401 GET /courses/00000000-0000-0000-0000-000000000000 "${alice%.*}.AAAA"
expect 401 GET /jobs/00000000-0000-0000-0000-000000000000/events ""

step "POST /courses: '$topic' returns 202 at once"
start=$(date +%s)
expect 202 POST /courses "$alice" "$(jq -cn --arg t "$topic" '{topic: $t}')" "e2e-$run_id"
job_id=$(jq -er .jobId "$OUT/body")
course_id=$(jq -er .courseId "$OUT/body")
[[ "$(jq -r .deduplicated "$OUT/body")" == false ]] || fail "new topic was deduplicated"
echo "job=$job_id course=$course_id"

step "one active generation per user: a second new topic while the first runs is 409 with the running job"
expect 409 POST /courses "$alice" "$(jq -cn --arg t "Second topic $run_id" '{topic: $t}')" "e2e-second-$run_id"
jq -e --arg j "$job_id" '.jobId == $j' "$OUT/body" >/dev/null || fail "409 body: $(cat "$OUT/body")"

step "GET /jobs/{id}/events: follow the stream until the job finishes"
sse follow "$job_id" "$alice" 180
echo "stream ended after $(( $(date +%s) - start ))s with $(wc -l < "$OUT/follow.jsonl" | tr -d ' ') events:"
jq -r '[.event, (.data.job.status // .data.status // ""), (.data.doneLessons // .data.job.doneLessons // "" | tostring)] | join(" ")' \
  "$OUT/follow.jsonl" | uniq -c | sed 's/^/  /'

grep -qi '^content-type: text/event-stream' "$OUT/follow.headers" || fail "not text/event-stream: $(cat "$OUT/follow.headers")"
grep -qi '^cache-control: no-cache' "$OUT/follow.headers" || fail "no Cache-Control: no-cache"
grep -qi '^x-accel-buffering: no' "$OUT/follow.headers" || fail "no X-Accel-Buffering: no"
grep -q '^retry: *3000' "$OUT/follow.raw" || fail "no 'retry: 3000' in the stream"

events="$OUT/follow.jsonl"
[[ "$(head -1 "$events" | jq -r .event)" == snapshot ]] || fail "first event is not a snapshot"
[[ "$(tail -1 "$events" | jq -r '.event + ":" + .data.status')" == "job.finished:COMPLETED" ]] \
  || fail "last event is not job.finished COMPLETED: $(tail -1 "$events")"
[[ "$(tail -2 "$events" | head -1 | jq -r '.event + ":" + .data.job.status')" == "job.status:COMPLETED" ]] \
  || fail "job.finished is not preceded by job.status COMPLETED"
jq -se '
  (map(.id) | length) == (map(.id) | unique | length)                                # unique ids
  and ([.[] | select(.event == "lesson.completed") | .data.doneLessons]
       | . as $d | length > 0 and ([range(1; length)] | all($d[.] > $d[. - 1])))    # progress only goes up
  and ([.[] | select(.event == "lesson.failed")] | length) == 0' "$events" >/dev/null \
  || fail "unexpected event sequence (duplicate ids, no lesson deltas, or progress going back)"
final=$(tail -2 "$events" | head -1)
total=$(jq -r .data.job.totalLessons <<<"$final")
(( total >= 9 && total <= 30 )) || fail "totalLessons $total outside 9..30"
# Every lesson is accounted for exactly once: SUCCEEDED in the last snapshot sent before its delta,
# or reported by a lesson.completed delta.
covered=$(jq -sr '
  (map(select(.event == "snapshot" or .event == "job.status")) | map(select(.data.lessons | length > 0)) | first // {data: {lessons: []}}) as $s
  | ([$s.data.lessons[] | select(.status == "SUCCEEDED") | .id] + [.[] | select(.event == "lesson.completed") | .data.lessonId])
  | unique | length' "$events")
[[ "$covered" == "$total" ]] || fail "$covered of $total lessons seen in snapshot + deltas"
deltas=$(jq -s '[.[] | select(.event == "lesson.completed")] | length' "$events")
echo "$deltas lesson.completed deltas, $total lessons, job COMPLETED"

step "GET /jobs/{id} agrees with the stream"
expect 200 GET "/jobs/$job_id" "$alice"
jq -e --argjson total "$total" '.status == "COMPLETED" and .error == null and .totalLessons == $total
  and .doneLessons == $total and .failedLessons == 0' "$OUT/body" >/dev/null \
  || fail "job: $(cat "$OUT/body")"

step "GET /courses/{id}: READY, shape within the configured bounds"
expect 200 GET "/courses/$course_id" "$alice"
cp "$OUT/body" "$OUT/course.json"
jq -e --argjson total "$total" '
  .status == "READY" and .currentJobId != null
  and (.modules | length) >= 3 and (.modules | length) <= 6
  and all(.modules[]; (.lessons | length) >= 3 and (.lessons | length) <= 5)
  and ([.modules[].lessons[]] | length) == $total
  and all(.modules[].lessons[]; .status == "SUCCEEDED")
  and all(.modules[]; (.videos | type) == "array"
    and (.videoSearchUrl | startswith("https://www.youtube.com/results?search_query=")))' "$OUT/course.json" >/dev/null \
  || fail "unexpected course: $(cat "$OUT/course.json")"
# No YOUTUBE_API_KEY in the e2e: lookups are off and every module offers a search link instead.

step "Postgres: every lesson's content stored; every lesson.requested published"
stored=$(psql "SELECT c.status || ':' || count(l.*) FROM courses c JOIN lessons l ON l.course_id = c.id
   WHERE c.id = '$course_id' AND l.status = 'SUCCEEDED' AND l.content IS NOT NULL
     AND l.content_schema_version = 1 GROUP BY c.status")
[[ "$stored" == "READY:$total" ]] || fail "stored rows: '$stored', want 'READY:$total'"
outbox=$(psql "SELECT count(*) || ':' || count(published_at) FROM outbox
   WHERE topic = 'lesson.requested' AND payload ->> 'jobId' = '$job_id'")
[[ "$outbox" == "$total:$total" ]] || fail "lesson.requested rows (all:published) = $outbox, want $total:$total"

step "the real worker generated the outline and every lesson"
logs=$(worker_logs)
grep '"outline generated"' <<<"$logs" | grep -qF "\"jobId\":\"$job_id\"" \
  || fail "no worker 'outline generated' log for job $job_id"
generated=$(grep '"lesson generated"' <<<"$logs" | grep -cF "\"jobId\":\"$job_id\"" || true)
(( generated >= total )) || fail "worker logged $generated 'lesson generated' for job $job_id, want $total"

if [[ "${FAKE_FAILURE_RATE:-0}" != 0 || "${FAKE_INVALID_JSON_RATE:-0}" != 0 ]]; then
  step "fault injection (failure ${FAKE_FAILURE_RATE:-0}, invalid JSON ${FAKE_INVALID_JSON_RATE:-0}): retried and repaired, still COMPLETED"
  # No retry and no repair at all would need a clean first try (0.8 x 0.7 = 0.56) for every one
  # of the course's ~16 tasks: about 1 in 10^4.
  metrics=$(worker_metrics)
  grep -E '^ttl_worker_(retries|repairs)_total' <<<"$metrics" || true
  grep -qE '^ttl_worker_(retries|repairs)_total' <<<"$metrics" \
    || fail "faults were injected but the worker reports no retries or repairs"
fi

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

step "GET /lessons/{id}/pdf: a PDF for an enrolled user, 404 for anyone else"
curl -sS -o "$OUT/lesson.pdf" -D "$OUT/pdf.headers" -w '%{http_code}' -H "Authorization: Bearer $alice" \
  "$API/lessons/$(jq -r '.modules[0].lessons[0].id' "$OUT/course.json")/pdf" > "$OUT/pdf.status"
[[ "$(cat "$OUT/pdf.status")" == 200 ]] || fail "PDF export: HTTP $(cat "$OUT/pdf.status")"
grep -qi '^content-type: application/pdf' "$OUT/pdf.headers" || fail "PDF export: $(cat "$OUT/pdf.headers")"
[[ "$(head -c 5 "$OUT/lesson.pdf")" == "%PDF-" ]] || fail "PDF export: not a PDF"
echo "$(wc -c < "$OUT/lesson.pdf" | tr -d ' ') bytes"
expect 404 GET "/lessons/$(jq -r '.modules[0].lessons[0].id' "$OUT/course.json")/pdf" "$carol"

step "reconnect after the end: final state from the snapshot, then job.finished, then close"
sse again "$job_id" "$alice" 10
jq -se --argjson total "$total" '
  length == 2
  and .[0].event == "snapshot" and .[0].data.job.status == "COMPLETED"
  and .[0].data.job.doneLessons == $total and all(.[0].data.lessons[]; .status == "SUCCEEDED")
  and .[1].event == "job.finished"' "$OUT/again.jsonl" >/dev/null \
  || fail "reconnect: $(cat "$OUT/again.jsonl")"

step "access control: carol cannot stream the job; bob joins the shared course and can"
expect 404 GET "/jobs/$job_id/events" "$carol"
first_lesson=$(jq -r '.modules[0].lessons[0].id' "$OUT/course.json")
expect 404 GET "/lessons/$first_lesson" "$bob"
variant="  $(echo "$topic" | tr '[:lower:]' '[:upper:]')! "   # normalises to the same topic
expect 202 POST /courses "$bob" "$(jq -cn --arg t "$variant" '{topic: $t}')" "e2e-bob-$run_id"
jq -e --arg c "$course_id" --arg j "$job_id" '.deduplicated == true and .courseId == $c and .jobId == $j' \
  "$OUT/body" >/dev/null || fail "bob's request did not join the shared course: $(cat "$OUT/body")"
expect 200 GET "/lessons/$first_lesson" "$bob"
sse bob "$job_id" "$bob" 10
[[ "$(tail -1 "$OUT/bob.jsonl" | jq -r .event)" == job.finished ]] || fail "bob's stream: $(cat "$OUT/bob.jsonl")"

step "llm_calls: every call of the job recorded once, with an estimated cost (fake price)"
calls=$(psql "SELECT count(*) || ':' || count(*) FILTER (WHERE est_cost_usd > 0) || ':' || count(DISTINCT lesson_id)
   || ':' || coalesce(sum(prompt_tokens + completion_tokens), 0) FROM llm_calls WHERE job_id = '$job_id'")
IFS=: read -r n_calls n_priced n_lessons job_tokens <<<"$calls"
echo "$n_calls calls ($n_priced priced) over $n_lessons lessons, $job_tokens tokens"
(( n_calls >= total + 1 )) || fail "$n_calls calls recorded, want at least the outline + $total lessons"
(( n_priced == n_calls && n_lessons == total && job_tokens > 0 )) || fail "llm_calls: $calls"

step "GET /jobs/{id}/calls: the same calls for the UI, and who served every lesson; hidden from carol"
expect 200 GET "/jobs/$job_id/calls" "$bob"
jq -e --argjson n "$n_calls" --argjson total "$total" '
  (.calls | length) == $n and (.servedBy | length) == $total
  and all(.servedBy[]; .provider == "fake")
  and ([.calls[] | select(.purpose == "OUTLINE")] | length) >= 1' "$OUT/body" >/dev/null \
  || fail "job calls: $(jq -c '{calls: (.calls | length), servedBy: (.servedBy | length)}' "$OUT/body")"
expect 404 GET "/jobs/$job_id/calls" "$carol"

step "GET /courses: lists the caller's courses with lesson counts"
expect 200 GET /courses "$bob"
jq -e --arg c "$course_id" --argjson total "$total" \
  'length == 1 and .[0].id == $c and .[0].status == "READY" and .[0].succeededLessons == $total' \
  "$OUT/body" >/dev/null || fail "bob's course list: $(cat "$OUT/body")"
expect 200 GET /courses "$carol"
[[ "$(jq length "$OUT/body")" == 0 ]] || fail "carol's course list is not empty: $(cat "$OUT/body")"

step "GET /admin/cost-report: needs admin:reports; estimates labelled; bob's join counted as a dedupe hit"
admin=$("$E2E/jwt.sh" token "e2e|admin-$run_id" admin:reports)
expect 403 GET "/admin/cost-report" "$alice"
from=$(jq -rn 'now - 3600 | todate')
expect 200 GET "/admin/cost-report?from=$from&top=100" "$admin"
jq -e --arg c "$course_id" --argjson tokens "$job_tokens" '
  (.costBasis | startswith("ESTIMATE"))
  and (.topCourses | map(select(.courseId == $c)) | .[0].tokens == $tokens and .[0].estimatedCostUsd > 0)
  and .dedupe.deduplicated >= 1 and .dedupe.generated >= 1
  and .dedupe.tokensSaved >= $tokens and .dedupe.estimatedCostSavedUsd > 0
  and .dedupe.hitRate > 0' "$OUT/body" >/dev/null \
  || fail "cost report: $(jq -c '{calls, dedupe, course: (.topCourses | map(select(.courseId == "'"$course_id"'")))}' "$OUT/body")"
jq -c '{calls: .calls.calls, estimatedCostUsd: .calls.estimatedCostUsd, dedupe}' "$OUT/body"

step "API health: Redis is a reported dependency, not a readiness gate"
api_management /actuator/health/dependencies >/dev/null || fail "dependencies (db, redis) not UP"

if [[ "${FAKE_RPM:-0}" != 0 ]]; then
  step "worker rate limiter (FAKE_RPM=$FAKE_RPM): calls were paced through Redis"
  metrics=$(worker_metrics)
  grep -E '^ttl_worker_rate_limit_' <<<"$metrics" || true
  grep -qE '^ttl_worker_rate_limit_waits_total' <<<"$metrics" || fail "no call waited for a rate limiter slot"
  ! grep -qE '^ttl_worker_rate_limit_fail_open_total' <<<"$metrics" || fail "the rate limiter failed open"
fi

echo "PASS: async course generation API -> Kafka -> worker (fake provider) -> API, followed over SSE"
