#!/usr/bin/env bash
# Clears every job, attempt and transition, and every workload object, so
# each evidence phase is audited on its own. Tenants and leases are kept:
# fences keep rising across phases, which is what a real deployment sees.
set -euo pipefail
# The tables go first: deleting objects first lets a controller see an
# attempt's object vanish and create a retry, which then outlives its job,
# and the controller leaves objects no job owns alone.
kubectl -n atlas-system exec "$(kubectl -n atlas-system get pods -l cnpg.io/cluster=atlas-pg,role=primary -o name | head -1)" \
  -c postgres -- psql -U postgres -d atlas -qc "TRUNCATE transitions, attempts, specs"
until [ "$(kubectl get jobs,pods -A -l atlas.dev/managed=true --no-headers 2>/dev/null | wc -l)" -eq 0 ]; do
  kubectl delete jobs,pods,deployments,services -A -l atlas.dev/managed=true --wait=false >/dev/null
  sleep 5
done
echo "jobs cleared"
