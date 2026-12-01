#!/usr/bin/env bash
# The whole stack on a local k3d cluster, through the same manifests as the VM.
#
#   deploy/k8s/local/up.sh          create the cluster (if needed), build, import, deploy
#   deploy/k8s/local/down.sh        delete the cluster
#
# Then: the app at http://localhost:8088/, the API at http://localhost:8088/api/..., and the e2e:
#   E2E_TARGET=k8s API_URL=http://localhost:8088/api deploy/compose/e2e/run.sh
#
# Needs docker, k3d, kubectl, openssl, perl, jq. The stack requests about 6.5 GiB of memory: give
# Docker at least 8 GiB, and stop the compose stack first.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
CLUSTER="${K3D_CLUSTER:-ttl}"
PORT="${K3D_HTTP_PORT:-8088}"

if ! k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
  # k3s ships Traefik (the ingress controller the manifests use) and local-path storage. The k3d
  # load balancer forwards host :$PORT to port 80 on the node, where Traefik listens.
  k3d cluster create "$CLUSTER" --servers 1 --agents 0 --wait \
    -p "${PORT}:80@loadbalancer"
fi
kubectl config use-context "k3d-$CLUSTER" >/dev/null

echo "--- building images (native arch)"
docker build -q -t ttl/api:dev -f "$ROOT/api/Dockerfile" "$ROOT"
docker build -q -t ttl/worker:dev -f "$ROOT/worker/Dockerfile" "$ROOT"
docker build -q -t ttl/web:dev -f "$ROOT/web/Dockerfile" "$ROOT/web"
k3d image import -c "$CLUSTER" ttl/api:dev ttl/worker:dev ttl/web:dev

echo "--- token issuer key (shared with the compose e2e and the web dev sign-in)"
[[ -f "$ROOT/deploy/compose/e2e/.keys/key.pem" ]] || "$ROOT/deploy/compose/e2e/jwt.sh" keys
kubectl create namespace ttl --dry-run=client -o yaml | kubectl apply -f -
kubectl -n ttl create configmap jwks \
  --from-file=jwks.json="$ROOT/deploy/compose/e2e/.keys/www/.well-known/jwks.json" \
  --dry-run=client -o yaml | kubectl apply -f -

existed=$(kubectl -n ttl get deployment api -o name 2>/dev/null || true)
"$ROOT/deploy/k8s/deploy.sh" "$ROOT/deploy/k8s/overlays/local"
if [[ -n "$existed" ]]; then
  # Rebuilt images keep the :dev tag, so running pods would keep the old ones.
  kubectl -n ttl rollout restart deployment/api deployment/worker deployment/web
  for d in api worker web; do kubectl -n ttl rollout status "deployment/$d" --timeout=300s; done
fi
echo "up: http://localhost:${PORT}/"
