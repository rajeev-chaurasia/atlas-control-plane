#!/usr/bin/env bash
# Sets Helm parameters on the Atlas Argo CD Application, which then syncs
# them. An empty value removes the parameter.
#   script/app_params.sh controller.clusterGPUs= controller.podNodeSelector=atlas.dev/pool=work
set -euo pipefail
CUR=$(kubectl -n argocd get application atlas -o json)
NEW=$(python3 - "$CUR" "$@" <<'PY'
import json, sys
app = json.loads(sys.argv[1])
params = {p["name"]: p.get("value", "") for p in app["spec"]["source"]["helm"].get("parameters", [])}
for kv in sys.argv[2:]:
    k, v = kv.split("=", 1)
    if v == "":
        params.pop(k, None)
    else:
        params[k] = v
print(json.dumps({"spec": {"source": {"helm": {"parameters": [{"name": k, "value": v} for k, v in sorted(params.items())]}}}}))
PY
)
BEFORE=$(kubectl -n argocd get application atlas -o jsonpath='{.status.reconciledAt}')
kubectl -n argocd patch application atlas --type merge -p "$NEW" >/dev/null
# The status still says Synced from before the patch until Argo CD looks again.
until [ "$(kubectl -n argocd get application atlas -o jsonpath='{.status.reconciledAt}')" != "$BEFORE" ]; do sleep 2; done
until [ "$(kubectl -n argocd get application atlas -o jsonpath='{.status.sync.status}/{.status.health.status}')" = "Synced/Healthy" ]; do sleep 5; done
kubectl -n atlas-system rollout status deploy/atlas-controller --timeout=5m >/dev/null
echo "parameters applied"
