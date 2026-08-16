# 0005: The release gate reads only Prometheus

## Decision

A release is a canary controller on two shards, started by changing Helm
parameters on the Argo CD Application. `atlas-gate` compares the canary's
reconcile error ratio, p99 write latency, restarts, availability and amount of
work against the stable track, using series labelled by track. Hard failures
roll back at once; otherwise the verdict waits for a five minute soak. Missing
evidence fails the release. The gate runs the stable image and may not import
Atlas's store.

## Why

A gate that read Atlas's own tables would let a broken release vouch for
itself through state it wrote. A canary that did no work has shown nothing, so
"no errors" with too few writes is a failure, not a pass.

## Consequences

- Promotion and rollback are visible in Argo CD and recorded as annotations on
  the Application, the same place an operator would look.
- The negative control replaces the gate with one that promotes anything at
  the end of the soak, to show the bad releases are actually bad.
