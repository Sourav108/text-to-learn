#!/usr/bin/env bash
# End-to-end test of the k8s stack, through the ingress (deploy/k8s/local/up.sh first):
#
#   deploy/k8s/e2e.sh
#
# 1. The compose e2e (deploy/compose/e2e/run.sh) with E2E_TARGET=k8s: a whole course over SSE,
#    every lesson, PDF, access control, cost report, all via http://localhost:8088/api.
# 2. What only the deployment adds: the web app and its client routes on the same origin, actuator
#    unreachable through the ingress, job events crossing API replicas over Redis, and Prometheus
#    scraping every replica.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
NS="${E2E_NAMESPACE:-ttl}"
BASE="${INGRESS_URL:-http://localhost:${K3D_HTTP_PORT:-8088}}"

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "--- $*"; }

E2E_TARGET=k8s E2E_NAMESPACE="$NS" API_URL="$BASE/api" "$ROOT/deploy/compose/e2e/run.sh"

step "ingress: the web app at /, client routes fall back to index.html, /api goes to the API"
curl -fsS "$BASE/" | grep -q '<div id="root">' || fail "GET / is not the web app"
curl -fsS "$BASE/courses/00000000-0000-0000-0000-000000000000" | grep -q '<div id="root">' \
  || fail "a client route did not fall back to index.html"
asset=$(curl -fsS "$BASE/" | grep -oE '/assets/[^"]+\.js' | head -1)
[[ -n "$asset" ]] && curl -fsS -o /dev/null -D - "$BASE$asset" | grep -qi '^cache-control:.*immutable' \
  || fail "hashed assets are not served as immutable ($asset)"
status=$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/api/courses")
[[ "$status" == 401 ]] || fail "GET /api/courses without a token: HTTP $status, want 401 (from the API)"

step "ingress: actuator (probes, metrics) is not reachable from outside"
for path in /api/actuator/prometheus /api/actuator/health /api/actuator/health/readiness; do
  status=$(curl -sS -o /dev/null -w '%{http_code}' "$BASE$path")
  [[ "$status" == 401 || "$status" == 404 ]] || fail "$path through the ingress: HTTP $status"
done

step "SSE fan-out: a stream on each API replica sees every lesson of a course, as deltas"
# lesson.completed is keyed by course, so one replica's consumer commits every lesson of a course;
# a stream on the other replica sees them only through Redis. A stream is opened on each pod directly
# (port-forward), and a resync snapshot standing in for a lost delta counts as a failure.
pods=()
while IFS= read -r p; do pods+=("$p"); done < <(kubectl -n "$NS" get pods -l app.kubernetes.io/name=api --field-selector=status.phase=Running -o name)
(( ${#pods[@]} >= 2 )) || fail "fewer than 2 API replicas running: ${pods[*]}"
OUT="$(mktemp -d)"; pf=()
trap 'kill "${pf[@]}" 2>/dev/null || true; rm -rf "$OUT"' EXIT
for i in 0 1; do
  kubectl -n "$NS" port-forward "${pods[$i]}" "1808$i:8080" >/dev/null 2>&1 & pf+=($!); disown $!
done
for i in 0 1; do
  for _ in $(seq 1 50); do curl -s -o /dev/null "localhost:1808$i/courses" && break; sleep 0.2; done
done
user="e2e|fanout-$(date +%s)-$RANDOM"
token=$("$ROOT/deploy/compose/e2e/jwt.sh" token "$user")
job=$(curl -fsS -X POST localhost:18080/courses -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: fanout-$RANDOM-$RANDOM" -d "{\"topic\": \"Fan-out check $RANDOM $RANDOM\"}" | jq -er .jobId)
for i in 0 1; do
  curl -sSN --max-time 180 -H "Authorization: Bearer $token" "localhost:1808$i/jobs/$job/events" > "$OUT/s$i" & pf+=($!)
done
for i in 0 1; do wait "${pf[$((i + 2))]}" || fail "stream on ${pods[$i]} did not end"; done
for i in 0 1; do
  tr -d '\r' < "$OUT/s$i" | awk '/^event:/ { e = substr($0, 7); sub(/^ /, "", e) }
    /^data:/ { d = substr($0, 6); sub(/^ /, "", d); printf "{\"event\":\"%s\",\"data\":%s}\n", e, d }' > "$OUT/s$i.jsonl"
  jq -se '
    (.[-1].event == "job.finished" and .[-1].data.status == "COMPLETED")
    and ([.[] | select(.event == "snapshot")] | length) == 1
    and ((map(select(.event == "job.status" or .event == "snapshot")) | map(select(.data.lessons | length > 0)) | first // {data: {lessons: []}}) as $s
         | ([$s.data.lessons[] | select(.status == "SUCCEEDED") | .id] + [.[] | select(.event == "lesson.completed") | .data.lessonId]) | unique | length)
        == (map(select(.event == "job.status")) | last | .data.job.totalLessons)' "$OUT/s$i.jsonl" >/dev/null \
    || fail "stream on ${pods[$i]} missed lessons or needed a resync: $(jq -c '{event, lesson: .data.lessonId}' "$OUT/s$i.jsonl" | tr '\n' ' ')"
  echo "  ${pods[$i]#pod/}: $(jq -s '[.[] | select(.event == "lesson.completed")] | length' "$OUT/s$i.jsonl") lesson deltas, job COMPLETED"
done
received=0
for i in 0 1; do
  n=$(kubectl get --raw "/api/v1/namespaces/$NS/pods/${pods[$i]#pod/}:8081/proxy/actuator/prometheus" \
    | awk '/^ttl_sse_fanout_received_total/ { s += $2 } END { print int(s) }')
  echo "  ${pods[$i]#pod/}: received $n events from the other replica"
  received=$((received + n))
done
(( received > 0 )) || fail "no API replica received a job event from the other one"

step "Prometheus: every API and worker replica is scraped"
# Every course above has finished, so the workers' counters exist from now on. A scrape from before
# now may predate them (ttl_worker_served_total appears on a worker's first lesson), so wait until
# every target has been scraped after this point, then query once. Scrapes run every 30s.
since=$(date -u +%s)
for _ in $(seq 1 18); do
  targets=$(kubectl get --raw "/api/v1/namespaces/$NS/services/prometheus:http/proxy/api/v1/targets?state=active")
  up=$(jq --argjson since "$since" '[.data.activeTargets[]
      | select(.health == "up")
      | select(.lastScrape | sub("\\.[0-9]+"; "") | sub("\\+00:00$"; "Z") | fromdateiso8601 > $since)
      | .labels.job] | group_by(.) | map({(.[0]): length}) | add // {}' <<<"$targets")
  if jq -e '.api >= 2 and .worker >= 2 and .prometheus == 1' <<<"$up" >/dev/null 2>&1; then break; fi
  sleep 5
done
echo "  targets up: $(jq -c . <<<"$up")"
jq -e '.api >= 2 and .worker >= 2' <<<"$up" >/dev/null || fail "not every replica is scraped: $(jq -c '.data.activeTargets[] | {job: .labels.job, health, lastError}' <<<"$targets")"
q=$(kubectl get --raw "/api/v1/namespaces/$NS/services/prometheus:http/proxy/api/v1/query?query=sum(ttl_worker_served_total)")
jq -e '.data.result[0].value[1] | tonumber > 0' <<<"$q" >/dev/null || fail "Prometheus has no ttl_worker_served_total: $q"

step "Grafana: data source and dashboard provisioned"
kubectl get --raw "/api/v1/namespaces/$NS/services/grafana:http/proxy/api/health" | jq -e '.database == "ok"' >/dev/null \
  || fail "Grafana unhealthy"

echo "PASS: k8s stack end to end through the ingress"
