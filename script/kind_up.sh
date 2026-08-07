#!/usr/bin/env bash
# Brings up Atlas on a local kind cluster: CloudNativePG, the chart, and a
# tenant set. One worker advertises four fake GPUs so GPU jobs schedule; the
# containers on it still run on CPU.
set -euo pipefail
cd "$(dirname "$0")/.."

TENANTS=${TENANTS:-8}
mkdir -p var

if ! kind get clusters | grep -qx atlas; then
  kind create cluster --config deploy/kind/cluster.yaml
fi
kind load docker-image atlas:dev atlas-workload:cpu --name atlas

helm repo add cnpg https://cloudnative-pg.github.io/charts >/dev/null 2>&1 || true
helm upgrade --install cnpg cnpg/cloudnative-pg -n cnpg-system --create-namespace --wait

kubectl patch node atlas-worker --subresource=status --type=json \
  -p '[{"op":"add","path":"/status/capacity/nvidia.com~1gpu","value":"4"}]' >/dev/null

kubectl create namespace atlas-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null
[ -f var/tenants.yaml ] || go run ./cmd/atlasctl gen-tenants -n "$TENANTS" -gpus 4 -max-queued 100 > var/tenants.yaml
kubectl -n atlas-system create secret generic atlas-tenants --from-file=tenants.yaml=var/tenants.yaml \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

helm upgrade --install atlas deploy/chart/atlas -n atlas-system --wait --timeout 10m
kubectl -n atlas-system get pods
