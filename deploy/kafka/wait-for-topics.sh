#!/usr/bin/env bash
# Waits until every topic declared in topics.txt exists. Never creates anything.
#
#   wait-for-topics.sh [topics.txt]
#
# The k8s init container of the API and the worker: they start only once the kafka-init Job
# (create-topics.sh) has provisioned the topics, as compose's service_completed_successfully does.
# Environment: BOOTSTRAP_SERVER (default localhost:9092), KAFKA_BIN (default /opt/kafka/bin),
# WAIT_INTERVAL seconds between checks (default 5), WAIT_TIMEOUT seconds before giving up (default
# 900; the kubelet then restarts the init container with backoff, and the pod shows the failure).
set -uo pipefail

FILE="${1:-$(dirname "$0")/topics.txt}"
BOOTSTRAP="${BOOTSTRAP_SERVER:-localhost:9092}"
BIN="${KAFKA_BIN:-/opt/kafka/bin}"
INTERVAL="${WAIT_INTERVAL:-5}"
DEADLINE=$(( $(date +%s) + ${WAIT_TIMEOUT:-900} ))

want=$(sed 's/#.*//' "$FILE" | awk 'NF { print $1 }' | sort -u)
[[ -n "$want" ]] || { echo "wait-for-topics: no topics declared in $FILE" >&2; exit 1; }

while true; do
  have=$("$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list 2>/dev/null | sort -u)
  missing=$(comm -23 <(echo "$want") <(echo "$have"))
  if [[ -z "$missing" ]]; then
    echo "wait-for-topics: all $(echo "$want" | wc -l | tr -d ' ') topics exist"
    exit 0
  fi
  if (( $(date +%s) >= DEADLINE )); then
    echo "wait-for-topics: gave up; still missing: $(echo "$missing" | tr '\n' ' ') (did the kafka-init Job fail?)" >&2
    exit 1
  fi
  echo "wait-for-topics: waiting for: $(echo "$missing" | tr '\n' ' ')"
  sleep "$INTERVAL"
done
