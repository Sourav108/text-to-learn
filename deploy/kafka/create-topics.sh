#!/usr/bin/env bash
# Creates the topics declared in topics.txt. Idempotent: safe to run on every deploy.
#
#   create-topics.sh [topics.txt]
#
# Environment:
#   BOOTSTRAP_SERVER    broker to talk to (default localhost:9092)
#   REPLICATION_FACTOR  for new topics (default 1: single broker)
#   KAFKA_BIN           directory with kafka-topics.sh (default /opt/kafka/bin)
#
# For each declared topic:
#   - missing: created with the declared partitions, retention.ms and cleanup.policy;
#   - fewer partitions than declared: partitions raised;
#   - more partitions than declared: reported, never lowered;
#   - retention.ms or cleanup.policy differ: reported (drift), never changed.
# The whole file is validated before anything is touched: any name containing '_',
# a malformed line or a duplicate name fails the run with nothing created.
#
# Exit status: 0 on success (drift and refused decreases are warnings), 1 otherwise.
# The last line is a summary: "topics: created=N raised=N unchanged=N warnings=N".
set -euo pipefail

FILE="${1:-$(dirname "$0")/topics.txt}"
BOOTSTRAP="${BOOTSTRAP_SERVER:-localhost:9092}"
RF="${REPLICATION_FACTOR:-1}"
BIN="${KAFKA_BIN:-/opt/kafka/bin}"

die() { echo "create-topics: $*" >&2; exit 1; }
warn() { echo "create-topics: WARNING: $*" >&2; warnings=$((warnings + 1)); }

[[ -r "$FILE" ]] || die "cannot read $FILE"

# --- 1. Parse and validate the declaration (no broker calls yet). -------------------
names=() parts=() retention=() policy=()
declare -A seen=()
lineno=0
while IFS= read -r line || [[ -n "$line" ]]; do
  lineno=$((lineno + 1))
  line="${line%%#*}"
  [[ -z "${line//[[:space:]]/}" ]] && continue
  read -r name p r c extra <<<"$line"
  [[ -z "${extra:-}" && -n "${c:-}" ]] \
    || die "$FILE:$lineno: want 'name partitions retention.ms cleanup.policy', got '$line'"
  [[ "$name" != *_* ]] || die "$FILE:$lineno: topic '$name' contains '_' (use dots only)"
  [[ "$name" =~ ^[a-z0-9]+(\.[a-z0-9-]+)*$ ]] \
    || die "$FILE:$lineno: topic '$name' must be lowercase <entity>.<event>[.dlq]"
  [[ "$p" =~ ^[1-9][0-9]*$ ]] || die "$FILE:$lineno: partitions '$p' must be a positive integer"
  [[ "$r" =~ ^(-1|[1-9][0-9]*)$ ]] || die "$FILE:$lineno: retention.ms '$r' must be -1 or positive"
  [[ "$c" =~ ^(delete|compact|compact,delete|delete,compact)$ ]] \
    || die "$FILE:$lineno: cleanup.policy '$c' is not delete, compact or both"
  [[ -z "${seen[$name]:-}" ]] || die "$FILE:$lineno: topic '$name' declared twice"
  seen[$name]=1
  names+=("$name") parts+=("$p") retention+=("$r") policy+=("$c")
done <"$FILE"
((${#names[@]} > 0)) || die "$FILE declares no topics"

# --- 2. One describe call for the current state of every topic. ---------------------
# Topic header lines look like:
#   Topic: course.requested  TopicId: ...  PartitionCount: 3  ReplicationFactor: 1  Configs: cleanup.policy=delete,retention.ms=604800000
describe="$("$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --exclude-internal)" \
  || die "cannot describe topics on $BOOTSTRAP"
declare -A cur_parts=() cur_configs=()
while IFS= read -r row; do
  [[ "$row" == *PartitionCount:* ]] || continue
  t="$(sed -E 's/^Topic: ([^[:space:]]+).*/\1/' <<<"$row")"
  cur_parts[$t]="$(sed -E 's/.*PartitionCount: ([0-9]+).*/\1/' <<<"$row")"
  cur_configs[$t]="$(sed -nE 's/.*Configs: ?(.*)$/\1/p' <<<"$row")"
done <<<"$describe"

config_value() { # config_value "k1=v1,k2=v2" key
  tr ',' '\n' <<<"$1" | sed -nE "s/^[[:space:]]*$2=(.*)$/\1/p"
}

# --- 3. Reconcile. ------------------------------------------------------------------
created=0 raised=0 unchanged=0 warnings=0
for i in "${!names[@]}"; do
  t="${names[$i]}" want_p="${parts[$i]}" want_r="${retention[$i]}" want_c="${policy[$i]}"
  if [[ -z "${cur_parts[$t]:-}" ]]; then
    "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic "$t" --partitions "$want_p" --replication-factor "$RF" \
      --config "retention.ms=$want_r" --config "cleanup.policy=$want_c" >/dev/null
    echo "created $t (partitions=$want_p retention.ms=$want_r cleanup.policy=$want_c)"
    created=$((created + 1))
    continue
  fi

  changed=0
  have_p="${cur_parts[$t]}"
  if ((want_p > have_p)); then
    "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --alter --topic "$t" --partitions "$want_p" >/dev/null
    echo "raised $t partitions $have_p -> $want_p"
    raised=$((raised + 1))
    changed=1
  elif ((want_p < have_p)); then
    warn "$t has $have_p partitions, topics.txt says $want_p: partitions are never lowered"
  fi

  have_r="$(config_value "${cur_configs[$t]}" retention.ms)"
  have_c="$(config_value "${cur_configs[$t]}" cleanup.policy)"
  [[ "$have_r" == "$want_r" ]] \
    || warn "drift: $t retention.ms is '${have_r:-broker default}', topics.txt says $want_r (not changed)"
  [[ "$have_c" == "$want_c" ]] \
    || warn "drift: $t cleanup.policy is '${have_c:-broker default}', topics.txt says $want_c (not changed)"

  ((changed)) || unchanged=$((unchanged + 1))
done

echo "topics: created=$created raised=$raised unchanged=$unchanged warnings=$warnings"
