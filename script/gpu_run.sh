#!/usr/bin/env bash
# Runs one training job and one inference service through Atlas on the real
# L4 node, and records what the workloads themselves report about the device.
# Expects the Application's controller.clusterGPUs set to 1: the L4 pool
# scales from zero, and Atlas only counts GPUs on nodes that exist.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=evidence/gpu
mkdir -p "$OUT"
REGISTRY=$(terraform -chdir=deploy/terraform output -raw registry)
TOKEN=$(go run ./script/yaml2json var/tenants-gke.yaml | python3 -c "import json,sys;print(json.load(sys.stdin)[0]['token'])")
KEY=gpu-$(date +%s)

forward() {
  kubectl -n atlas-system port-forward svc/atlas-api 18080:80 >/dev/null 2>&1 &
  PF=$!
  sleep 3
}
forward
trap 'kill $PF 2>/dev/null || true' EXIT
submit() {
  curl -sf -X POST http://127.0.0.1:18080/v1/jobs -H "Authorization: Bearer $TOKEN" -d "$1"
}
get() {
  # A port-forward does not survive a dropped connection to the cluster.
  kill -0 "$PF" 2>/dev/null || forward
  curl -sf http://127.0.0.1:18080/v1/jobs/"$1" -H "Authorization: Bearer $TOKEN"
}
TRAIN=$(submit "{\"kind\":\"training\",\"name\":\"l4-train\",\"idempotency_key\":\"$KEY-train\",\"gpus\":1,
  \"image\":\"$REGISTRY/workload:cuda\",\"command\":[\"python\",\"train.py\"],\"cpu_millis\":2000,\"memory_mib\":8192}" \
  | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
echo "training job $TRAIN submitted; waiting for the L4 node to scale up and the pod to start"
POD=""
for _ in $(seq 1 120); do
  POD=$(kubectl get pods -A -l "atlas.dev/job=$TRAIN" \
    -o jsonpath='{range .items[?(@.status.phase!="Pending")]}{.metadata.namespace}/{.metadata.name}{end}' || true)
  [ -n "$POD" ] && break
  sleep 10
done
NS=${POD%%/*}
kubectl -n "$NS" get pod "${POD#*/}" -o jsonpath='{.spec.nodeName}' > "$OUT/train-node.txt"
# Atlas deletes a training pod once its outcome is in the ledger, so the log
# is read while the pod is still there.
# A dropped connection ends the follow early; follow again until the result
# line is in or the pod is gone.
for _ in $(seq 1 30); do
  kubectl -n "$NS" logs -f "${POD#*/}" > "$OUT/train-log.txt" || true
  tail -1 "$OUT/train-log.txt" | python3 -c "import json,sys;json.load(sys.stdin)" 2>/dev/null && break
  kubectl -n "$NS" get pod "${POD#*/}" >/dev/null 2>&1 || break
  sleep 5
done
tail -1 "$OUT/train-log.txt" > "$OUT/train-result.json"
for _ in $(seq 1 60); do
  STATE=$(get "$TRAIN" | python3 -c "import json,sys;print(json.load(sys.stdin)['state'])" || true)
  [ "$STATE" = SUCCEEDED ] || [ "$STATE" = FAILED ] && break
  sleep 5
done
get "$TRAIN" > "$OUT/train-job.json"
kubectl get node "$(cat "$OUT/train-node.txt")" -o jsonpath='{.metadata.labels.cloud\.google\.com/gke-accelerator} {.metadata.labels.node\.kubernetes\.io/instance-type}' > "$OUT/train-node-type.txt"
cat "$OUT/train-result.json"

INF=$(submit "{\"kind\":\"inference\",\"name\":\"l4-serve\",\"idempotency_key\":\"$KEY-serve\",\"gpus\":1,\"replicas\":1,
  \"image\":\"$REGISTRY/workload:cuda\",\"command\":[\"python\",\"serve.py\"],\"cpu_millis\":1000,\"memory_mib\":4096}" \
  | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
for _ in $(seq 1 90); do
  STATE=$(get "$INF" | python3 -c "import json,sys;print(json.load(sys.stdin)['state'])" || true)
  [ "$STATE" = RUNNING ] && break
  sleep 10
done
get "$INF" > "$OUT/serve-job.json"
SVC=$(python3 -c "import json;print(json.load(open('$OUT/serve-job.json'))['object'])")
kubectl -n "$NS" port-forward "svc/$SVC" 18081:80 >/dev/null 2>&1 &
PF2=$!
sleep 3
python3 - "$OUT/serve-result.json" <<'PY'
import json, sys, urllib.request
body = json.dumps({"inputs": [[0.0] * 784, [1.0] * 784]}).encode()
req = urllib.request.Request("http://127.0.0.1:18081/predict", data=body, method="POST")
with urllib.request.urlopen(req, timeout=10) as r:
    out = json.load(r)
json.dump(out, open(sys.argv[1], "w"))
print(out)
PY
kill $PF2 2>/dev/null || true
curl -sf -X DELETE http://127.0.0.1:18080/v1/jobs/"$INF" -H "Authorization: Bearer $TOKEN" > /dev/null
ls -la "$OUT"
