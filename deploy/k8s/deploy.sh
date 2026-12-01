#!/usr/bin/env bash
# Applies an overlay and waits until the stack is healthy.
#
#   deploy/k8s/deploy.sh <overlay dir>        e.g. deploy/k8s/overlays/local
#
# The kafka-init Job is deleted first: a Job's template is immutable, and deleting it makes the
# topic provisioning run again on every deploy (create-topics.sh is idempotent). The API and the
# worker wait for the topics in their init containers, so apply order does not matter.
set -euo pipefail

OVERLAY="${1:?usage: deploy.sh <overlay dir>}"
NS="${NAMESPACE:-ttl}"
TIMEOUT="${DEPLOY_TIMEOUT:-600s}"

kubectl -n "$NS" delete job kafka-init --ignore-not-found --wait=true
kubectl apply -k "$OVERLAY"

echo "--- waiting for the topics (kafka-init)"
if ! kubectl -n "$NS" wait --for=condition=complete job/kafka-init --timeout="$TIMEOUT"; then
  kubectl -n "$NS" logs job/kafka-init --tail=50 || true
  exit 1
fi
kubectl -n "$NS" logs job/kafka-init --tail=1

echo "--- waiting for rollouts"
for w in statefulset/postgres statefulset/kafka statefulset/redis statefulset/prometheus \
         deployment/api deployment/worker deployment/web deployment/grafana; do
  kubectl -n "$NS" rollout status "$w" --timeout="$TIMEOUT"
done
# Overlay extras (the local token issuer).
for d in $(kubectl -n "$NS" get deployment -o name); do
  kubectl -n "$NS" rollout status "$d" --timeout="$TIMEOUT"
done
kubectl -n "$NS" get pods -o wide
