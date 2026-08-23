#!/usr/bin/env bash
# Runs one load phase inside the cluster and collects its raw output into
# evidence/<name>/, then audits ownership from outside the cluster.
#   script/evidence_run.sh NAME [atlas-load flags...]
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=$1; shift
OUT=evidence/$NAME
IMAGE=$(kubectl -n atlas-system get deploy atlas-api -o jsonpath='{.spec.template.spec.containers[0].image}')
mkdir -p "$OUT"

kubectl apply -f - <<YAML >/dev/null
apiVersion: v1
kind: ServiceAccount
metadata: {name: atlas-load, namespace: atlas-system}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: atlas-load, namespace: atlas-system}
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [list, delete]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: atlas-load, namespace: atlas-system}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: atlas-load}
subjects: [{kind: ServiceAccount, name: atlas-load, namespace: atlas-system}]
---
# The object recorder watches every Atlas-written object in every namespace.
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: atlas-load-record}
rules:
  - apiGroups: [""]
    resources: [pods, services, configmaps]
    verbs: [list, watch]
  - apiGroups: [apps]
    resources: [deployments]
    verbs: [list, watch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: atlas-load-record}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: atlas-load-record}
subjects: [{kind: ServiceAccount, name: atlas-load, namespace: atlas-system}]
YAML

ARGS=$(printf '"%s",' "$@")
kubectl -n atlas-system delete job "load-$NAME" --ignore-not-found >/dev/null
kubectl apply -f - <<YAML >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: load-$NAME, namespace: atlas-system, labels: {app.kubernetes.io/name: atlas-load}}
spec:
  backoffLimit: 0
  template:
    metadata: {labels: {app.kubernetes.io/name: atlas-load, job-name: load-$NAME}}
    spec:
      serviceAccountName: atlas-load
      restartPolicy: Never
      nodeSelector: {atlas.dev/pool: system}
      containers:
        - name: load
          image: $IMAGE
          command: [/usr/local/bin/atlas-load]
          args: [${ARGS}"-label=$NAME", "-out=/out", "-serve=:8088", "-record"]
          env:
            - name: ATLAS_DATABASE_URL
              valueFrom: {secretKeyRef: {name: atlas-pg-app, key: uri}}
          resources:
            requests: {cpu: "1", memory: 512Mi}
          volumeMounts:
            - {name: out, mountPath: /out}
            - {name: tenants, mountPath: /tenants, readOnly: true}
      volumes:
        - {name: out, emptyDir: {}}
        - {name: tenants, secret: {secretName: atlas-tenants}}
YAML

echo "load-$NAME running; waiting for it to finish"
POD=""
until [ -n "$POD" ]; do
  POD=$(kubectl -n atlas-system get pods -l job-name="load-$NAME" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
  sleep 2
done
until kubectl -n atlas-system logs "$POD" 2>/dev/null | grep -q '"msg":"load done"'; do
  if kubectl -n atlas-system get pod "$POD" -o jsonpath='{.status.phase}' | grep -q Failed; then
    kubectl -n atlas-system logs "$POD" | tail -20
    exit 1
  fi
  sleep 15
done

kubectl -n atlas-system port-forward "pod/$POD" 18088:8088 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
sleep 3
for f in run.json requests.csv timeline.csv kills.csv objects.jsonl.gz; do
  curl -sf "http://127.0.0.1:18088/files/$f" -o "$OUT/$f" || rm -f "$OUT/$f"
done
curl -sf http://127.0.0.1:18088/done >/dev/null || true
kill $PF 2>/dev/null || true

# Ownership audit, from this machine, against the cluster and its database.
PW=$(kubectl -n atlas-system get secret atlas-pg-app -o jsonpath='{.data.password}' | base64 -d)
kubectl -n atlas-system port-forward svc/atlas-pg-rw 15432:5432 >/dev/null 2>&1 &
PF=$!
sleep 3
go run ./cmd/atlas-audit -db "postgres://atlas:$PW@127.0.0.1:15432/atlas?sslmode=require" \
  -kubeconfig "${KUBECONFIG:-$HOME/.kube/config}" -recording "$OUT/objects.jsonl.gz" -out "$OUT/audit.json" > /dev/null || true
kill $PF 2>/dev/null || true
# Stale writes the fences refused, by where, over the run. A refused write
# leaves no object behind, so the audit cannot count these itself.
SECS=$(python3 -c "import json,datetime as d;r=json.load(open('$OUT/run.json'));print(int((d.datetime.now(d.timezone.utc)-d.datetime.fromisoformat(r['started'].replace('Z','+00:00'))).total_seconds())+60)")
kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 19090:9090 >/dev/null 2>&1 &
PF=$!
sleep 3
curl -sf --data-urlencode "query=sum by (at) (increase(atlas_fence_rejections_total[${SECS}s]))" \
  http://127.0.0.1:19090/api/v1/query -o "$OUT/fence_rejections.json" || echo "no fence rejection counts: Prometheus unreachable"
kill $PF 2>/dev/null || true
python3 -c "import json;a=json.load(open('$OUT/audit.json'));print('audit:',a['jobs'],'jobs',a['objects'],'objects',a['recorded_events'],'recorded events',a['recording_gaps'],'gaps',a['total_violations'],'violations')"
ls -la "$OUT"
