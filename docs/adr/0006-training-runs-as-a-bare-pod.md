# 0006: Training runs as a bare Pod, and the audit records objects as they are written

## Decision

A training attempt is a Pod with `restartPolicy: Never`, created by Atlas
itself, not a Kubernetes Job. Once the attempt's outcome is in the ledger,
Atlas deletes the pod. The ownership audit no longer relies on what is left
in the cluster at the end of a run: a recorder watches every object Atlas
writes from before the first submission, and the audit judges the last
version of each, plus whether any job ever had two unfinished workloads at
the same moment.

## Why

The second 15,000 job ownership run on GKE stalled in the drain. Atlas had
written a Job for every admitted attempt, but with about 9,500 Jobs in the
cluster the Job controller took up to 526 seconds to create a Job's pod, and
work nodes with room to spare sat nearly idle at 36 running pods. That run
is kept as [`evidence/ownership-jobs`](../../evidence/ownership-jobs): never
more than 202 jobs running at once, a median of none, and 2,809 jobs still
open when the drain window closed. Since
[0004](0004-retries-belong-to-atlas.md) every Job had `backoffLimit: 0`, so
the Job controller added nothing to Atlas's own retry handling; it only put a
second, slower controller between admission and the scheduler.

Finished pods also had to go. Left in place they stay in the scheduler's and
kubelets' working set until the cluster's terminated-pod garbage collection
removes them, which on GKE appeared to begin near a thousand. That removal is the
reason the audit needs its own recording: a listing at the end would see only
the last few hundred of fifteen thousand pods.

## Consequences

- Pod failures map directly to attempt failures: a non-zero exit, an
  eviction, or the pod disappearing with its node.
- A pod create is checked by quota and admission at once, where a Job's pod
  was checked later by the Job controller. A refusal for quota still held by a
  pod shutting down, or for a namespace whose default service account does
  not exist yet, is retried on the next pass; any other refusal fails the
  attempt.
- Training logs go with the pod. Atlas records the outcome, not the output.
- The fence and ownership admission policies cover pods instead of Jobs.
- The recorder can miss an object only if its watch has to start over from a
  fresh listing; each such restart is counted as a gap in the audit report.
