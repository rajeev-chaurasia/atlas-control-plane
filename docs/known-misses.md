# Known misses

Written adversarially: each entry is something a reader could use to argue the
claims are weaker than they look, stated before they have to find it.

## Ownership

- **Deletes are not fenced at the API server.** An admission policy sees only
  the old object on delete, which says nothing about who is deleting it. A
  controller that lost its shard and kept running could delete a workload
  another controller now owns. Postgres still refuses its moves, the audit
  would show the missing workload as a job whose object disappeared, and the
  job would be retried, but the workload would have been interrupted.
- **The fence settle period is a wait, not a proof.** The API server checks
  writes against its cached copy of the fence ConfigMap. A new holder waits
  two seconds after raising the fence before writing. A cache more than two
  seconds stale would judge that holder's first writes against the old fence,
  which only ever errs toward refusing the new holder, never toward admitting
  the old one.
- **The queue bound per tenant can be exceeded slightly.** The count and the
  insert happen in one statement under read committed, so concurrent submits
  for one tenant can each see room for one more. The overshoot is bounded by
  that tenant's submissions in flight at once.

## Admission

- **Capacity is what nodes report now.** Atlas counts GPUs on nodes that
  exist. A GPU pool that scales from zero shows no capacity, so nothing is
  admitted and the autoscaler never sees a pending pod. The real GPU run sets
  the capacity explicitly with `controller.clusterGPUs`.
- **Fairness has no memory.** Shares are computed from what each tenant holds
  right now. A tenant that waited a long time gets no credit for it.
- **A tenant's own GPU job can hold up its CPU job.** Order within a tenant and
  priority class is strict, so an inference service submitted behind that
  tenant's waiting GPU job waits too. This showed up in the kind end to end run
  and is the intended trade against starving large jobs.

## Evidence

- **Most saturation pods ran on KWOK nodes.** The API server, scheduler, Job
  controller and Atlas are real; kubelets, image pulls and container start-up
  are not. A run at lower load on real nodes is published beside it to show the
  difference.
- **One real GPU.** The project's quota is a single L4, so the GPU path is
  proven end to end once for training and once for inference. Quota
  enforcement at scale is shown against simulated GPUs.
- **Tokens are static.** Tenant tokens are hashed at rest but never rotate.
