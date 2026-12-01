#!/usr/bin/env bash
# Deletes the local k3d cluster and everything in it (volumes included).
set -euo pipefail
k3d cluster delete "${K3D_CLUSTER:-ttl}"
