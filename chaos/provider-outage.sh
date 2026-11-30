#!/usr/bin/env bash
# Provider-outage test: the primary provider is down for the whole run, driven by the fake
# provider's failure rate.
#
# The worker is recreated with LLM_PROVIDERS=fake,fake and FAKE_FAILURE_RATE=1,0: the primary
# fake fails every call, the secondary (model fake-2) is healthy. worker-2 is stopped so every
# task goes through the one worker whose metrics are published. The course must still complete,
# every lesson must record that fake-2 served it, and the worker must report the primary's
# breaker open and calls failing over to the secondary.
#
# Needs the same stack as kill-worker.sh. Leaves the worker running with the outage config and
# worker-2 stopped; the CI job tears the stack down afterwards.
source "$(dirname "$0")/lib.sh"

DEADLINE="${CHAOS_DEADLINE:-300}"

step "recreate the worker with the primary down (LLM_PROVIDERS=fake,fake FAKE_FAILURE_RATE=1,0)"
"${COMPOSE[@]}" stop worker-2 >/dev/null
LLM_PROVIDERS=fake,fake FAKE_FAILURE_RATE=1,0 FAKE_INVALID_JSON_RATE=0 BREAKER_OPEN_FOR=1h \
  "${COMPOSE[@]}" up -d --no-deps --force-recreate --wait --wait-timeout 120 worker
# A fresh worker starts with the breaker closed; any earlier backlog may already open it, which the
# assertions below allow (they check this worker's lifetime, not this course alone).
echo "primary breaker state at start: $(metric 'ttl_worker_breaker_state{provider="fake"}') (0 closed, 2 open)"

run_id="$(date +%s)-$RANDOM"
token=$("$E2E/jwt.sh" token "outage|$run_id")
step "generate a course while the primary is down"
job=$(post_course "$token" "Provider outage topic, run $run_id" "outage-$run_id")
wait_finished "$DEADLINE" "$job"
assert_completed "$job"

step "every lesson was served by the secondary"
served=$(psql "SELECT coalesce(generated_by_provider, '-') || '/' || coalesce(generated_by_model, '-') || ':' || count(*)
               FROM lessons l JOIN jobs j ON j.course_id = l.course_id WHERE j.id = '$job'
               GROUP BY generated_by_provider, generated_by_model ORDER BY 1")
echo "$served"
[[ "$served" =~ ^fake/fake-2:[0-9]+$ ]] || fail "lessons not all served by fake/fake-2: $served"

step "the primary's breaker opened and calls failed over"
opened=$(metric 'ttl_worker_breaker_transitions_total{from="closed",provider="fake",reason="failures",to="open"}')
state=$(metric 'ttl_worker_breaker_state{provider="fake"}')
# Every reason: circuit_open once the breaker is open, retry_after_failure for a task whose first
# attempt hit the primary before it opened.
failovers=$(metric 'ttl_worker_failovers_total{from="fake",')
lessons=$(metric 'ttl_worker_served_total{kind="lesson",model="fake-2",provider="fake"}')
primary=$(metric 'ttl_worker_served_total{kind="lesson",model="fake-1",provider="fake"}')
echo "breaker opened $opened time(s), state $state; $failovers failovers; lessons served by fake-2: $lessons, by fake-1: $primary"
(( opened >= 1 && state == 2 )) || fail "the primary's breaker did not open"
(( failovers >= lessons && lessons > 0 && primary == 0 )) || fail "lessons were not carried by the secondary"
