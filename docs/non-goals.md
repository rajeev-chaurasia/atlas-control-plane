# Non-goals

Written before the feature list, so that the scope cannot quietly grow to fit
whatever the measurements turn out to flatter.

## Not a scheduler

Atlas decides whether a tenant's job may start and in what order. Where its pod
lands is still kube-scheduler's decision. Nothing here bin-packs GPUs, scores
nodes, or preempts running work. A high priority job waits for capacity rather
than evicting a low priority one.

## No gang scheduling, no fractional GPUs

A training job is one pod. An inference service is one Deployment. Multi-pod
jobs that must start together, MIG partitions and MPS sharing are out of scope,
and quotas count whole GPUs.

## No model quality claims

The training and inference workloads are deliberately small. They exist to
prove that a job admitted by Atlas reaches a real GPU, runs, and reports back,
not to say anything about the model it trains.

## Simulated nodes are not a performance result for nodes

The saturation runs place most of their pods on KWOK nodes, which have no
kubelet and no container runtime. The API server, kube-scheduler, the Job
controller and Atlas are all real; pod start-up, image pulls and GPU runtime
behaviour are not. Numbers from those runs describe the control plane only,
and a separate run at lower load on real nodes shows how far the two differ.

## One cluster, one region

No federation, no cross-cluster failover, and no claim about behaviour across a
regional outage. Postgres runs in the same cluster as the control plane.

## Minimal identity

Each tenant authenticates with a static bearer token, and isolation in the
cluster comes from one namespace per tenant with RBAC, a ResourceQuota and a
default-deny NetworkPolicy. There is no SSO, no token rotation, and no audit
log beyond the lifecycle ledger.

## At least once execution

Atlas records exactly one terminal outcome per accepted job. The job itself can
run more than once: if a node disappears after the training script wrote its
output but before the pod reported success, the retry runs it again. Each
attempt carries the job's idempotency key so that a workload can make its own
side effects safe, but Atlas cannot do that for it.
