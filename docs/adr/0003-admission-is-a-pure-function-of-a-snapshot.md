# 0003: Admission is a pure function of a snapshot

## Decision

Each admission round reads tenants, their current holdings, and the first 64
eligible jobs of each tenant, and passes them to `admission.Plan`, which uses
no clock, no randomness and no state between rounds. Priority classes are
strict; within a class the next job comes from the tenant with the lowest
`(held jobs + held GPUs) / weight`; within a tenant and class, jobs start in
submission order. When the job whose turn it is fits its tenant but not the
cluster's free GPUs, no further GPU job is admitted that round.

## Why

Weighted fair queueing with virtual time needs that time to survive a leader
change, which would make it one more thing to fence. Weighting by current
holdings needs nothing from the previous leader and gives the same answer for
the same snapshot, which the property tests check under shuffled input.

The GPU reservation exists because, without it, a stream of one-GPU jobs from
other tenants keeps an eight-GPU job waiting forever. The first version let a
small job slip through in the same round the large one was found blocked; the
starvation test caught it.

## Consequences

- Fairness is over what tenants hold now, not over history: a tenant that
  just finished a large job gets no credit for having waited.
- A head job that cannot fit its own tenant's budget blocks that tenant's
  class rather than letting smaller jobs pass it.
- `script/check_layers` keeps `admission` and `lifecycle` free of database and
  cluster imports so this stays testable without either.
