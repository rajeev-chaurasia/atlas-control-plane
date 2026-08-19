#!/usr/bin/env bash
# Advertises GPUS (default 64) nvidia.com/gpu on every work node, as an
# extended resource. The scheduler and quotas then count GPUs on these CPU
# machines exactly as they would real ones. A node created later, for example
# after a node failure, does not have them until this runs again.
set -euo pipefail
GPUS=${1:-64}
for n in $(kubectl get nodes -l atlas.dev/pool=work -o name); do
  kubectl patch "$n" --subresource=status --type=json \
    -p "[{\"op\":\"add\",\"path\":\"/status/capacity/nvidia.com~1gpu\",\"value\":\"$GPUS\"}]" >/dev/null
done
kubectl get nodes -l atlas.dev/pool=work -o jsonpath='{range .items[*]}{.metadata.name} {.status.allocatable.nvidia\.com/gpu}{"\n"}{end}' | awk '{s+=$2; n++} END {print n " work nodes, " s " GPUs advertised"}'
