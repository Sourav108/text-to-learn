#!/usr/bin/env bash
# Kill-worker chaos test (PLAN.md, Measurable Outcomes: "Zero lost jobs"), scaled for CI.
#
# Two workers share the consumer group. While CHAOS_COURSES courses generate, a worker is killed
# with SIGKILL every CHAOS_KILL_EVERY seconds (alternating worker and worker-2) and started again,
# up to CHAOS_MAX_KILLS times; then the run must finish on its own. Kills closer together than the
# consumer session timeout (15s) plus a rebalance keep the group from ever settling, which tests
# the kill rate rather than recovery.
# A killed worker never commits the records it was working on, so after the group rebalances they
# are redelivered to a live worker; results it had already published but not committed arrive
# twice and the API ignores the duplicate. Passes only if every job COMPLETED with every lesson
# SUCCEEDED: zero lost jobs, zero lost lessons, nothing stuck QUEUED.
#
# Needs the stack from docker-compose.yml + e2e + chaos overrides, the e2e keys (jwt.sh keys),
# curl and jq. CI runs it with FAKE_LATENCY=1s and CONSUMER_CONCURRENCY=3, so generation lasts
# long enough for several kills to land mid-generation.
source "$(dirname "$0")/lib.sh"

COURSES="${CHAOS_COURSES:-16}"
FIRST_KILL="${CHAOS_FIRST_KILL:-8}"
KILL_EVERY="${CHAOS_KILL_EVERY:-20}"
MAX_KILLS="${CHAOS_MAX_KILLS:-5}"
DEADLINE="${CHAOS_DEADLINE:-600}"
MIN_KILLS="${CHAOS_MIN_KILLS:-3}"

run_id="$(date +%s)-$RANDOM"

step "start $COURSES courses, one user each"
# One user per course: a single user would hit the per-user rate limit and daily quota (M4).
jobs=()
for i in $(seq 1 "$COURSES"); do
  token=$("$E2E/jwt.sh" token "chaos|$run_id-$i")
  jobs+=("$(post_course "$token" "Chaos topic $i, run $run_id" "chaos-$run_id-$i")")
done
echo "${#jobs[@]} jobs started"

step "kill a worker (SIGKILL) after ${FIRST_KILL}s, then every ${KILL_EVERY}s, up to $MAX_KILLS times; wait for every job"
start=$(date +%s)
kills=0
mid=0
victims=(worker worker-2)
while (( $(running "${jobs[@]}") > 0 )); do
  (( $(date +%s) - start < DEADLINE )) || fail "$(running "${jobs[@]}") jobs still running after ${DEADLINE}s"
  if (( kills == 0 )); then sleep "$FIRST_KILL"; else sleep "$KILL_EVERY"; fi
  live=$(running "${jobs[@]}")
  (( live > 0 )) || break
  (( kills < MAX_KILLS )) || continue
  victim=${victims[$(( kills % 2 ))]}
  in_flight=$(psql "SELECT count(*) FROM lessons l JOIN jobs j ON j.course_id = l.course_id
                    WHERE j.id IN ($(sql_list "${jobs[@]}")) AND l.status = 'QUEUED'")
  echo "t+$(( $(date +%s) - start ))s: kill -9 $victim ($live jobs running, $in_flight lessons queued or in progress)"
  container=$("${COMPOSE[@]}" ps -q "$victim")
  docker kill --signal KILL "$container" >/dev/null
  kills=$(( kills + 1 ))
  (( in_flight > 0 )) && mid=$(( mid + 1 ))
  docker start "$container" >/dev/null # the same container, as a restart policy would
done
echo "all jobs finished after $(( $(date +%s) - start ))s and $kills kills ($mid while lessons were in flight)"
(( mid >= MIN_KILLS )) || fail "only $mid kills landed mid-generation, want at least $MIN_KILLS: slow generation down"

step "zero lost jobs"
assert_completed "${jobs[@]}"
dups=$("${COMPOSE[@]}" logs --no-log-prefix api 2>/dev/null | grep -c 'duplicate or stale' || true)
echo "API ignored $dups duplicate or stale results (redelivered after a kill)"
