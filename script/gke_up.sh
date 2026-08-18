#!/usr/bin/env bash
# Creates the GKE evidence cluster and installs everything around Atlas:
# CloudNativePG, kube-prometheus-stack, an OpenTelemetry collector, Argo CD,
# and the KWOK controller. Atlas itself is then deployed by Argo CD.
set -euo pipefail
cd "$(dirname "$0")/.."
PROJECT=${PROJECT:?set PROJECT}
VERSION=${VERSION:-$(git rev-parse --short HEAD)}
TENANTS=${TENANTS:-96}

terraform -chdir=deploy/terraform init -input=false >/dev/null
terraform -chdir=deploy/terraform apply -input=false -auto-approve -var "project=$PROJECT"
REGISTRY=$(terraform -chdir=deploy/terraform output -raw registry)
eval "$(terraform -chdir=deploy/terraform output -raw get_credentials)"

if ! gcloud artifacts docker images describe "$REGISTRY/atlas:$VERSION" >/dev/null 2>&1; then
  gcloud builds submit --project "$PROJECT" --region us-central1 --config deploy/cloudbuild.yaml \
    --service-account "$(terraform -chdir=deploy/terraform output -raw build_service_account)" \
    --gcs-source-staging-dir "gs://$(terraform -chdir=deploy/terraform output -raw build_bucket)/source" \
    --substitutions "_REGISTRY=$REGISTRY,_VERSION=$VERSION" .
fi

helm repo add cnpg https://cloudnative-pg.github.io/charts >/dev/null 2>&1 || true
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add argo https://argoproj.github.io/argo-helm >/dev/null 2>&1 || true
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update >/dev/null

helm upgrade --install cnpg cnpg/cloudnative-pg -n cnpg-system --create-namespace --version 0.29.2 --wait
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack -n monitoring --create-namespace --version 94.2.2 \
  -f deploy/gke/prometheus-values.yaml --wait --timeout 10m
helm upgrade --install tempo grafana/tempo -n monitoring --version 1.24.4 --wait
helm upgrade --install otel-collector open-telemetry/opentelemetry-collector -n monitoring --version 0.183.2 \
  -f deploy/gke/otel-values.yaml --wait
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace --version 10.20.0 -f deploy/gke/argocd-values.yaml --wait

# KWOK: simulated nodes for the saturation run. The controller only acts on
# nodes annotated kwok.x-k8s.io/node=fake, so real nodes are untouched.
KWOK=v0.8.0
# GKE refuses KWOK's FlowSchema, which claims the reserved "exempt" priority
# level, so it is dropped; the controller works without it, only with API
# priority and fairness applied to it like any other client.
curl -sSL "https://github.com/kubernetes-sigs/kwok/releases/download/${KWOK}/kwok.yaml" \
  | python3 -c "import sys,re;docs=re.split(r'(?m)^---\\s*$',sys.stdin.read());print('\\n---\\n'.join(d for d in docs if not re.search(r'(?m)^kind: FlowSchema',d)))" \
  | kubectl apply -f - >/dev/null
kubectl apply -f "https://github.com/kubernetes-sigs/kwok/releases/download/${KWOK}/stage-fast.yaml" >/dev/null
kubectl apply -f deploy/kwok/pod-complete.yaml

kubectl create namespace atlas-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null
mkdir -p var
[ -f var/tenants-gke.yaml ] || go run ./cmd/atlasctl gen-tenants -n "$TENANTS" -gpus 16 -max-queued 400 > var/tenants-gke.yaml
kubectl -n atlas-system create secret generic atlas-tenants --from-file=tenants.yaml=var/tenants-gke.yaml \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

awk -v tag="$VERSION" -v repo="$REGISTRY/atlas" '
      /name: image.tag/ {sub(/REPLACED_BY_SCRIPT/, tag)}
      /name: image.repository/ {sub(/REPLACED_BY_SCRIPT/, repo)}
      {print}' deploy/argocd/application.yaml | kubectl apply -f -
echo "waiting for Argo CD to deploy Atlas"
kubectl -n argocd wait application/atlas --for=jsonpath='{.status.health.status}'=Healthy --timeout=15m
kubectl -n atlas-system get pods
