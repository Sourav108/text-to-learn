#!/usr/bin/env bash
# Checks create-topics.sh against a live broker. Run where kafka-topics.sh exists, e.g.:
#
#   docker compose -f deploy/compose/docker-compose.yml run --rm --no-deps \
#     --entrypoint /kafka-setup/test-create-topics.sh kafka-init
#
# Assumes kafka-init already ran (compose up). Checks:
#   1. every topic in topics.txt exists with the declared partitions and configs;
#   2. a rerun changes nothing;
#   3. a name containing '_' fails the run and creates nothing (not even valid lines);
#   4. partitions are raised, never lowered.
# Scratch topics are named ci.test-<random>.* and deleted at the end.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
BOOTSTRAP="${BOOTSTRAP_SERVER:-localhost:9092}"
BIN="${KAFKA_BIN:-/opt/kafka/bin}"
TMP="$(mktemp -d)"
RUN="ci.test-$RANDOM$RANDOM"

cleanup() {
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --delete --if-exists --topic "$RUN.*" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok   $*"; }
topics() { "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" "$@"; }
partitions() { topics --describe --topic "$1" | sed -nE 's/.*PartitionCount: ([0-9]+).*/\1/p'; }
summary() { tail -n 1 "$1"; }

# 1. Declared topics exist as declared.
while read -r name p r c; do
  [[ -z "$name" || "$name" == \#* ]] && continue
  row="$(topics --describe --topic "$name" | grep PartitionCount)" || fail "$name missing"
  [[ "$row" == *"PartitionCount: $p"* ]] || fail "$name: want $p partitions: $row"
  [[ "$row" == *"retention.ms=$r"* ]] || fail "$name: want retention.ms=$r: $row"
  [[ "$row" == *"cleanup.policy=$c"* ]] || fail "$name: want cleanup.policy=$c: $row"
done <"$HERE/topics.txt"
pass "every topic in topics.txt exists with its partitions, retention.ms and cleanup.policy"

# 2. Rerun is a no-op.
"$HERE/create-topics.sh" "$HERE/topics.txt" >"$TMP/rerun.log" 2>&1 || { cat "$TMP/rerun.log"; fail "rerun failed"; }
declared=$(grep -cvE '^[[:space:]]*(#|$)' "$HERE/topics.txt")
[[ "$(summary "$TMP/rerun.log")" == "topics: created=0 raised=0 unchanged=$declared warnings=0" ]] \
  || { cat "$TMP/rerun.log"; fail "rerun was not a no-op"; }
pass "rerun changes nothing ($(summary "$TMP/rerun.log"))"

# 3. An underscore anywhere rejects the whole file before anything is created.
printf '%s 1 604800000 delete\n%s_bad 1 604800000 delete\n' "$RUN.good" "$RUN" >"$TMP/bad.txt"
if "$HERE/create-topics.sh" "$TMP/bad.txt" >"$TMP/bad.log" 2>&1; then
  cat "$TMP/bad.log"; fail "a name with '_' was accepted"
fi
grep -q "contains '_'" "$TMP/bad.log" || { cat "$TMP/bad.log"; fail "wrong error for '_'"; }
topics --list | grep -qF "$RUN" && fail "a topic was created from a rejected file"
pass "a name containing '_' fails the run and creates nothing"

# 4. Partitions go up, never down.
echo "$RUN.grow 1 604800000 delete" >"$TMP/grow.txt"
"$HERE/create-topics.sh" "$TMP/grow.txt" >/dev/null
[[ "$(partitions "$RUN.grow")" == 1 ]] || fail "$RUN.grow not created with 1 partition"
echo "$RUN.grow 3 604800000 delete" >"$TMP/grow.txt"
"$HERE/create-topics.sh" "$TMP/grow.txt" >"$TMP/up.log" 2>&1
[[ "$(partitions "$RUN.grow")" == 3 ]] || { cat "$TMP/up.log"; fail "partitions not raised to 3"; }
grep -q "raised $RUN.grow partitions 1 -> 3" "$TMP/up.log" || { cat "$TMP/up.log"; fail "raise not reported"; }
echo "$RUN.grow 2 604800000 delete" >"$TMP/grow.txt"
"$HERE/create-topics.sh" "$TMP/grow.txt" >"$TMP/down.log" 2>&1 || { cat "$TMP/down.log"; fail "a refused decrease failed the run"; }
[[ "$(partitions "$RUN.grow")" == 3 ]] || fail "partitions were lowered"
grep -q "never lowered" "$TMP/down.log" || { cat "$TMP/down.log"; fail "refused decrease not reported"; }
pass "partitions are raised (1 -> 3) and never lowered (3 stays 3 when 2 is declared)"

# Drift is reported, not changed.
echo "$RUN.grow 3 86400000 delete" >"$TMP/grow.txt"
"$HERE/create-topics.sh" "$TMP/grow.txt" >"$TMP/drift.log" 2>&1
grep -q "drift: $RUN.grow retention.ms" "$TMP/drift.log" || { cat "$TMP/drift.log"; fail "drift not reported"; }
topics --describe --topic "$RUN.grow" | grep -q "retention.ms=604800000" || fail "drift was changed"
pass "config drift is reported and left unchanged"

echo "create-topics.sh: all checks passed"
