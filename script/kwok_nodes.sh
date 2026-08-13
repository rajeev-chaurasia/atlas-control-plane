#!/usr/bin/env bash
# Adds (or with "delete", removes) simulated nodes. Each advertises eight
# GPUs and carries KWOK's taint, so only pods that tolerate it, which Atlas
# adds during simulated runs, can land there.
set -euo pipefail
N=${1:-180}
if [ "${2:-}" = "delete" ]; then
  kubectl delete nodes -l type=kwok --wait=false
  exit 0
fi
for i in $(seq 0 $((N - 1))); do
  cat <<NODE
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-$i
  annotations:
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
  labels:
    type: kwok
    kubernetes.io/hostname: kwok-node-$i
    kubernetes.io/os: linux
    kubernetes.io/arch: amd64
spec:
  taints:
    - {key: kwok.x-k8s.io/node, value: fake, effect: NoSchedule}
status:
  allocatable: {cpu: "64", memory: 512Gi, pods: "110", nvidia.com/gpu: "8"}
  capacity: {cpu: "64", memory: 512Gi, pods: "110", nvidia.com/gpu: "8"}
NODE
done | kubectl apply -f - >/dev/null
kubectl get nodes -l type=kwok --no-headers | wc -l
