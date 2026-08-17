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

kubectl -n atlas-system port-forward svc/atlas-api 18080:80 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
sleep 3
submit() {
  curl -sf -X POST http://127.0.0.1:18080/v1/jobs -H "Authorization: Bearer $TOKEN" -d "$1"
}
get() {
  curl -sf http://127.0.0.1:18080/v1/jobs/"$1" -H "Authorization: Bearer $TOKEN"
}
TRAIN=$(submit "{\"kind\":\"training\",\"name\":\"l4-train\",\"idempotency_key\":\"$KEY-train\",\"gpus\":1,
  \"image\":\"$REGISTRY/workload:cuda\",\"command\":[\"python\",\"train.py\"],\"cpu_millis\":2000,\"memory_mib\":8192}" \
  | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
echo "training job $TRAIN submitted; waiting for the L4 node to scale up and the job to finish"
for _ in $(seq 1 120); do
  STATE=$(get "$TRAIN" | python3 -c "import json,sys;print(json.load(sys.stdin)['state'])")
  [ "$STATE" = SUCCEEDED ] || [ "$STATE" = FAILED ] && break
  sleep 10
done
get "$TRAIN" > "$OUT/train-job.json"
NS=$(python3 -c "import json;print(json.load(open('$OUT/train-job.json'))['namespace'])")
OBJ=$(python3 -c "import json;print(json.load(open('$OUT/train-job.json'))['object'])")
kubectl -n "$NS" logs "job/$OBJ" | tail -1 > "$OUT/train-result.json"
kubectl -n "$NS" get pod -l "job-name=$OBJ" -o jsonpath='{.items[0].spec.nodeName}' > "$OUT/train-node.txt"
kubectl get node "$(cat "$OUT/train-node.txt")" -o jsonpath='{.metadata.labels.cloud\.google\.com/gke-accelerator} {.metadata.labels.node\.kubernetes\.io/instance-type}' > "$OUT/train-node-type.txt"
cat "$OUT/train-result.json"

INF=$(submit "{\"kind\":\"inference\",\"name\":\"l4-serve\",\"idempotency_key\":\"$KEY-serve\",\"gpus\":1,\"replicas\":1,
  \"image\":\"$REGISTRY/workload:cuda\",\"command\":[\"python\",\"serve.py\"],\"cpu_millis\":1000,\"memory_mib\":4096}" \
  | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
for _ in $(seq 1 90); do
  STATE=$(get "$INF" | python3 -c "import json,sys;print(json.load(sys.stdin)['state'])")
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
