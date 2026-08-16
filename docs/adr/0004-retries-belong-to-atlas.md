# 0004: Retries belong to Atlas, not to the Job controller

## Decision

Training Jobs are created with `backoffLimit: 0`. A failed pod fails its Job,
and Atlas records the attempt as failed, requeues the job with a jittered
exponential backoff, and later admits a new attempt under a new object name.

## Why

A Kubernetes-level retry holds the tenant's GPUs while it backs off, outside
Atlas's accounting, and its attempts are invisible to the ledger. Retrying
through the queue releases the capacity, counts the attempt against the job's
limit, and puts the retry behind work that was waiting.

## Consequences

- Each attempt has its own object, named from the job id and attempt number,
  so a repeated create after a crash collides with the first instead of
  starting a second workload.
- Execution is at least once. A workload that wrote its output and then lost
  its node is run again; it receives `ATLAS_IDEMPOTENCY_KEY` to make that safe.
