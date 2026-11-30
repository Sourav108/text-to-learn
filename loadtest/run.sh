#!/usr/bin/env bash
# k6 load test against the compose stack with the fake LLM provider. Never run it against a
# real provider: it would spend a day's free quota in seconds (PLAN.md, Measurable Outcomes).
#
#   deploy/compose/e2e/jwt.sh keys
#   docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.e2e.yml \
#     -f deploy/compose/docker-compose.loadtest.yml --profile apps up -d --build --wait
#   loadtest/run.sh
#
# Settings (env): VUS (30), RAMP (30s), HOLD (2m), USERS (200 simulated users), ZIPF_S (1.0),
# K6_IMAGE. Output: the k6 summary, the API's own dedupe figures from GET /admin/cost-report for
# the run's time window, and everything under $OUT (default loadtest/out/<timestamp>).
#
# k6 runs in a container on the compose network and calls the API by its service name, so this
# works the same on a laptop and on a CI runner.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JWT="$ROOT/deploy/compose/e2e/jwt.sh"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/docker-compose.yml" -f "$ROOT/deploy/compose/docker-compose.e2e.yml"
  -f "$ROOT/deploy/compose/docker-compose.loadtest.yml" --profile apps)
K6_IMAGE="${K6_IMAGE:-grafana/k6:1.8.3}"
USERS="${USERS:-200}"
OUT="${OUT:-$ROOT/loadtest/out/$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$OUT"

api_container=$("${COMPOSE[@]}" ps -q api)
[[ -n "$api_container" ]] || { echo "the api container is not running; start the stack first (see the header)" >&2; exit 1; }
network=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{"\n"}}{{end}}' "$api_container" | head -1)
# The worker image is distroless (no shell), so read its environment from the container config.
worker_env=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$("${COMPOSE[@]}" ps -q worker)")
worker_provider=$(grep -E '^LLM_PROVIDERS=' <<<"$worker_env" | cut -d= -f2-)
[[ -n "$worker_provider" ]] || worker_provider=$(grep -E '^LLM_PROVIDER=' <<<"$worker_env" | cut -d= -f2-)
worker_provider="${worker_provider:-fake}"
[[ "$worker_provider" =~ ^(fake,?)+$ ]] || { echo "worker provider is '$worker_provider': load tests run against the fake provider only" >&2; exit 1; }

echo "--- worker: provider $worker_provider; $(grep -E '^FAKE_' <<<"$worker_env" | tr '\n' ' ')"
# Tokens must outlive the whole run (minting, ramp, HOLD, ramp-down, the cost report): 2 hours,
# and HOLD is capped below that, so a long run cannot turn into 401s that look like a regression.
[[ "${HOLD:-2m}" =~ ^[0-9]+[smh]$ ]] || { echo "HOLD='${HOLD:-}': use <n>s, <n>m or <n>h" >&2; exit 1; }
hold_s=$(sed -E 's/^([0-9]+)s$/\1/; s/^([0-9]+)m$/\1*60/; s/^([0-9]+)h$/\1*3600/' <<<"${HOLD:-2m}" | bc 2>/dev/null || echo bad)
[[ "$hold_s" =~ ^[0-9]+$ && "$hold_s" -le 6000 ]] || { echo "HOLD='${HOLD:-}': use <n>s, <n>m or <n>h, at most 100m" >&2; exit 1; }
export E2E_TOKEN_TTL=7200
echo "--- minting $USERS user tokens (valid 2 hours) and an admin token"
run_id=$(date +%s)
{
  printf '{"users":['
  for ((i = 0; i < USERS; i++)); do
    (( i > 0 )) && printf ','
    printf '"%s"' "$("$JWT" token "k6|user-$run_id-$i")"
  done
  printf ']}'
} > "$OUT/tokens.json"
admin=$("$JWT" token "k6|admin-$run_id" admin:reports)

start=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "--- k6 ($K6_IMAGE) on network $network, from $start"
set +e
docker run --rm --network "$network" \
  -v "$ROOT/loadtest/k6:/scripts:ro" -v "$OUT:/out" \
  -e BASE_URL=http://api:8080 -e TOKENS=/out/tokens.json -e SUMMARY_OUT=/out/summary.json \
  -e VUS -e RAMP -e HOLD -e ZIPF_S \
  "$K6_IMAGE" run --quiet /scripts/courses.js | tee "$OUT/k6.txt"
k6_status=${PIPESTATUS[0]}
set -e
end=$(date -u -v+1M +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '+1 minute' +%Y-%m-%dT%H:%M:%SZ)

echo "--- the API's view (GET /admin/cost-report, $start to $end)"
curl -fsS -H "Authorization: Bearer $admin" \
  "http://localhost:8080/admin/cost-report?from=$start&to=$end" > "$OUT/cost-report.json"
jq '{dedupe, calls: {calls: .calls.calls, estimatedCostUsd: .calls.estimatedCostUsd}}' "$OUT/cost-report.json"

rm -f "$OUT/tokens.json"   # short-lived, but no reason to keep them
echo "--- results in $OUT"
exit "$k6_status"
