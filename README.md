# Atlas Control Plane

A multi-tenant control plane for ML training and inference on Kubernetes.
Tenants submit training jobs and inference services; Atlas admits them against
per-tenant GPU quotas, concurrency budgets and priorities, reconciles them into
Kubernetes workloads, and records every lifecycle transition in Postgres.

## Claims this repository has to earn

1. Ownership is never violated: across 15,000 submissions from 96 tenants, no
   Kubernetes object is created by a controller that did not hold the lease
   for it, lands in another tenant's namespace, or duplicates a live attempt.
2. Under saturation the control plane stays bounded: with 1,400 jobs running
   concurrently and arrivals above capacity, admission sheds load instead of
   queueing without limit, and the submit path keeps a bounded p99.
3. Failures recover without an operator: injected pod, node, dependency and
   bad-release failures are detected through SLOs and repaired or rolled back
   automatically.

Each claim is backed by raw measurements under `evidence/`, a validator that
recomputes every published number, and a negative control showing that the
harness fails when the mechanism behind the claim is switched off.

Status: under construction. Numbers appear here only once the evidence for them
is committed.

See [docs/non-goals.md](docs/non-goals.md) for what this project does not do.
