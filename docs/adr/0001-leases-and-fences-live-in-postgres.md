# 0001: Leases and fences live in Postgres

## Decision

Admission and each of the sixteen tenant shards are leased through a row in
Postgres. Every grant increments that row's fence. Every state change a
controller makes is a single statement conditional on the job's current state
and on the lease row still carrying the controller's fence, read `FOR SHARE`.

## Why

Postgres is already the system of record for jobs, so a lease there is
checked in the same transaction as the write it protects. A lease in etcd
(the Kubernetes Lease object) would put the check and the write in two
systems, with a window between them.

Reading the lease row `FOR SHARE` makes a takeover wait for any write that is
already checking the old fence. Without it, a write that read the fence just
before the takeover could commit just after, and the new holder's first
decision would be made on state the old holder was still changing.
`TestTakeoverWaitsForAWriteUnderTheOldFence` holds this open on purpose and
times the takeover.

All time comparisons use `clock_timestamp()`, the database clock at the
moment the statement runs, so a replica with a skewed clock cannot decide that
someone else's lease has lapsed.

## Consequences

- Shards bound the blast radius of a stuck replica to one sixteenth of tenants.
- Changing the shard count moves tenants between fences and needs a drain.
- A holder also stops itself at a local deadline measured from before its
  last successful renewal, which is earlier than the database expiry. This is
  a courtesy that saves wasted work; correctness rests on the fence.
