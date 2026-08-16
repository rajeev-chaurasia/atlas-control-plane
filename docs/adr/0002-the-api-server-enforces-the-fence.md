# 0002: The Kubernetes API server enforces the fence

## Decision

Each shard has a ConfigMap holding its current fence. A controller that wins
a shard raises that value before writing anything. A ValidatingAdmissionPolicy
rejects any create or update by the controller's service account whose
`atlas.dev/fence` annotation is lower than the shard's recorded fence. A second
policy requires every such object to carry shard and tenant labels and to live
in its tenant's namespace, and a third lets a fence only rise and forbids
deleting it.

## Why

Postgres refuses a stale fence, but the workload object is written to a
different system. A controller that recorded its claim and then stalled before
calling the API server would, on waking, write an object for a shard it no
longer owns. Only the system that stores the object can refuse that write at
the moment it happens.

The ownership negative control is built with every fence compiled out and a
pause injected between the claim and the write. The same pause with fences on
is the positive run.

## Consequences

- The API server judges against its own cached copy of the ConfigMap, so a new
  holder waits a settle period after raising the fence before writing.
- Deletes are not fenced: an admission policy sees the old object on delete,
  which says nothing about who is deleting it. A stale controller could delete
  a workload. See `docs/known-misses.md`.
- The policies only match the controller's own service account, so the Job
  and Deployment controllers updating status and annotations are unaffected.
