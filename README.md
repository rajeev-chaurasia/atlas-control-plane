# Atlas Control Plane

A multi-tenant control plane for ML training and inference on Kubernetes.
Tenants submit training jobs and inference services over HTTP or gRPC; Atlas
admits them against per-tenant GPU quotas, concurrency budgets and priorities,
reconciles them into Kubernetes workloads, and records every lifecycle move in
Postgres. Releases of Atlas itself go out as canaries through Argo CD and are
promoted or rolled back by an SLO gate.

## What it does

- **One API, two transports.** HTTP and gRPC share one core. A repeated
  submission with the same idempotency key returns the original job; the same
  key with a different spec is a conflict.
- **Admission.** Priorities, weighted shares across tenants, per-tenant GPU
  quotas and concurrency budgets. When the queue is full, submissions are shed
  with 429 or `RESOURCE_EXHAUSTED` instead of queueing without limit.
- **Sharded controllers with fenced leases.** Controller replicas own 16
  shards through leases in Postgres. Every write carries the shard's fence, and
  both Postgres and the Kubernetes API server refuse a write from a holder whose
  fence is stale.
- **Lifecycle ledger.** Every state move is recorded in Postgres, with retries
  and backoff owned by Atlas rather than the Job controller.
- **Gated releases.** A new Atlas version runs as a canary on two shards
  through Argo CD. `atlas-gate` reads Prometheus and promotes it or rolls it
  back, and a running sync of a bad release is ended so the rollback lands.

## Results

Measured on GKE with the load generator and fault injector in `cmd/`. Each row
is one run under `evidence/`, and `script/validate_evidence` recomputes every
number from the raw files. Runs marked as having fences, backpressure or the
gate switched off are the same workload without that mechanism, for
comparison. The scale runs count GPUs advertised on CPU nodes, so they measure
the control plane, not GPU runtime; the `gpu` run is a real NVIDIA L4.

<!-- results:start -->
| Phase | What ran | Result |
|---|---|---|
| `chaos-blind` | 4 injected failures; **release gate set to promote every canary** | **0 of 4 recovered without intervention**; release 0/4 |
| `chaos` | 48 injected failures | **47 of 48 recovered without intervention**; dependency 12/12, median 58 s, worst 153 s; node 12/12, median 67 s, worst 167 s; pod 12/12, median 18 s, worst 66 s; release 11/12, median 306 s, worst 323 s |
| `gpu` | one training job and one inference service submitted to Atlas, 1 GPU each, placed on a nvidia-l4 g2-standard-8 node | training SUCCEEDED on NVIDIA L4 (CUDA true), 400 steps, loss 2.30 to 0.83; inference RUNNING on NVIDIA L4 (CUDA true), answered 2 predictions |
| `ownership-jobs` | 15000 submissions from 96 tenants, half HTTP and half gRPC; 55 controller pods killed during the run | 14250 accepted, 750 replays answered with the original job, 0 shed, 0 server errors; submit p50 2.2 ms, p99 4.0 ms over 15000 successful requests; peak 202 jobs running at once and 10546 queued; median 0 running while work was queued (3303 s); audit of 14250 jobs and 11835 objects: **0 ownership violations** |
| `ownership-pause-fenced` | 6000 submissions from 96 tenants, half HTTP and half gRPC; 10 controller pods killed during the run; controllers frozen at random for 25 s right after claiming work, long enough to lose their shard, then left to write | 5711 accepted, 289 replays answered with the original job, 0 shed, 0 server errors; submit p50 2.1 ms, p99 3.2 ms over 6000 successful requests; peak 545 jobs running at once and 95 queued; median 333 running while work was queued (290 s); 6 stale writes refused (6 by the API server, 0 by Postgres); audit of 5711 jobs and 6002 objects recorded from creation (61053 watch events, 0 gaps): **0 ownership violations** |
| `ownership-pause-unfenced` | 6000 submissions from 96 tenants, half HTTP and half gRPC; 10 controller pods killed during the run; controllers frozen at random for 25 s right after claiming work, long enough to lose their shard, then left to write; **every fence switched off**: Postgres checks compiled out and the API server policies removed | 5711 accepted, 289 replays answered with the original job, 0 shed, 0 server errors; submit p50 2.1 ms, p99 3.9 ms over 6000 successful requests; peak 539 jobs running at once and 93 queued; median 373 running while work was queued (341 s); audit of 5711 jobs and 6002 objects recorded from creation (63310 watch events, 0 gaps): **14 ownership violations** |
| `ownership-skewed` | 15000 submissions from 96 tenants, half HTTP and half gRPC; 54 controller pods killed during the run | 9329 accepted, 589 replays answered with the original job, 5082 shed, 0 server errors; submit p50 2.1 ms, p99 3.4 ms over 9918 successful requests; peak 419 jobs running at once and 6375 queued; median 141 running while work was queued (3303 s); audit of 9329 jobs and 7877 objects: **0 ownership violations** |
| `ownership` | 15000 submissions from 96 tenants, half HTTP and half gRPC; 11 controller pods killed during the run | 14250 accepted, 750 replays answered with the original job, 0 shed, 0 server errors; submit p50 1.7 ms, p99 3.6 ms over 15000 successful requests; peak 1293 jobs running at once and 385 queued; median 899 running while work was queued (668 s); audit of 14250 jobs and 14928 objects recorded from creation (131798 watch events, 0 gaps): **0 ownership violations** |
| `saturation-unbounded` | 24001 submissions from 96 tenants, half HTTP and half gRPC; **backpressure switched off**: nothing shed, the queue unbounded | 22802 accepted, 1199 replays answered with the original job, 0 shed, 0 server errors; submit p50 2.1 ms, p99 3.2 ms over 24001 successful requests; peak 1400 jobs running at once and 16484 queued; median 1308 running while work was queued (2462 s); audit of 22802 jobs and 22485 objects recorded from creation (219394 watch events, 0 gaps): **0 ownership violations** |
| `saturation` | 24001 submissions from 96 tenants, half HTTP and half gRPC | 10321 accepted, 461 replays answered with the original job, 13219 shed, 0 server errors; submit p50 2.0 ms, p99 3.5 ms over 10782 successful requests; peak 1400 jobs running at once and 4008 queued; median 1309 running while work was queued (1186 s); audit of 10321 jobs and 10461 objects recorded from creation (100784 watch events, 0 gaps): **0 ownership violations** |

Generated by `go run ./script/readme_numbers` from `evidence/*/summary.json`; CI fails if this table and the evidence disagree.
<!-- results:end -->

## Architecture

```mermaid
flowchart TB
    T[Tenants] -->|HTTP and gRPC| API[atlas-api<br/>shared inflight budget<br/>bounded queues]
    API -->|idempotent submit| PG[(Postgres<br/>jobs, attempts, ledger, leases)]
    subgraph CTRL[atlas-controller replicas]
        ADM[admission leader<br/>priority, weighted share,<br/>GPU quota, budgets]
        SH[shard owners 0..15<br/>reconcile jobs into workloads]
    end
    PG <-->|fenced moves| ADM
    PG <-->|fenced claims and moves| SH
    SH -->|Pods, Deployments, Services<br/>with fence annotation| K8S[Kubernetes API server]
    K8S -->|ValidatingAdmissionPolicy<br/>rejects stale fences| K8S
    K8S --> N[GPU and CPU nodes]
    PROM[Prometheus] -->|SLOs by track| GATE[atlas-gate]
    GATE -->|promote or roll back| ARGO[Argo CD Application]
    ARGO -->|Helm parameters| CTRL

    classDef edge fill:#e8f1fb,stroke:#3b78c3,color:#0b2545
    classDef core fill:#e9f7ef,stroke:#2e8b57,color:#0b3d20
    classDef store fill:#fff4e0,stroke:#d08a00,color:#4a3000
    classDef k8s fill:#f2ecfb,stroke:#7a4fc2,color:#2b1452
    classDef ops fill:#fde9ec,stroke:#c2405a,color:#4a0f1c
    class T,API edge
    class ADM,SH core
    class PG store
    class K8S,N k8s
    class PROM,GATE,ARGO ops
    style CTRL fill:#f5fbf7,stroke:#2e8b57
```

### How a stale controller is stopped

A shard's lease carries a fence that rises with every grant. The new holder
raises the shard's fence in a ConfigMap before writing, and the API server's
admission policy compares every write by the controller against it. Postgres
checks the same fence on every claim and move.

```mermaid
sequenceDiagram
    participant A as controller A (fence 7)
    participant DB as Postgres
    participant B as controller B
    participant K as API server
    A->>DB: claim object for job J under fence 7
    Note over A: stalls longer than the lease TTL
    B->>DB: lease expired, take shard (fence 8)
    B->>K: raise shard fence to 8
    B->>DB: claim J under fence 8
    B->>K: create J's workload, fence 8: allowed
    Note over A: wakes up
    A->>K: create J's workload, fence 7
    K-->>A: denied: stale fence
    A->>DB: any move under fence 7
    DB-->>A: no row updated
```

### How a release is gated

```mermaid
flowchart TB
    R[atlasctl release -tag X] -->|canary.enabled, canary.tag| APP[Argo CD Application]
    APP --> C[canary controller on shards 0 and 1]
    APP --> S[stable controllers on shards 2..15]
    C & S -->|metrics with track label| P[Prometheus]
    P --> G{atlas-gate}
    G -->|restart or error ratio: at once| RB[roll back]
    G -->|after soak: p99, availability,<br/>enough work, shards held| PR[promote]
    RB & PR -->|Helm parameters and decision annotation| APP

    classDef ops fill:#fde9ec,stroke:#c2405a,color:#4a0f1c
    classDef core fill:#e9f7ef,stroke:#2e8b57,color:#0b3d20
    classDef bad fill:#fff4e0,stroke:#d08a00,color:#4a3000
    class R,APP,P,G ops
    class C,S,PR core
    class RB bad
```

## Correctness contract

Atlas records exactly one terminal outcome per accepted job. Execution is at
least once: a workload whose node disappears after it wrote its output runs
again under a new attempt. Every attempt carries `ATLAS_IDEMPOTENCY_KEY` so a
workload can make its own side effects safe; Atlas cannot do that for it.

A repeated submission with the same tenant, idempotency key and spec returns
the original job, over either transport. The same key with a different spec is
a conflict (409 or `ALREADY_EXISTS`), never a second job.

## Design decisions

- [0001](docs/adr/0001-leases-and-fences-live-in-postgres.md) Leases and fences live in Postgres
- [0002](docs/adr/0002-the-api-server-enforces-the-fence.md) The Kubernetes API server enforces the fence
- [0003](docs/adr/0003-admission-is-a-pure-function-of-a-snapshot.md) Admission is a pure function of a snapshot
- [0004](docs/adr/0004-retries-belong-to-atlas.md) Retries belong to Atlas, not to the Job controller
- [0005](docs/adr/0005-the-release-gate-reads-only-prometheus.md) The release gate reads only Prometheus
- [0006](docs/adr/0006-training-runs-as-a-bare-pod.md) Training runs as a bare Pod, and the audit records objects as they are written

## Layout

| Path | What it holds |
|---|---|
| `internal/admission` | The admission policy, a pure function with property tests |
| `internal/lifecycle` | Every legal state move and the retry backoff |
| `internal/store`, `internal/lease`, `internal/leader` | Postgres records, fenced leases, and running work only while a lease can be proven |
| `internal/reconcile`, `internal/fence` | Jobs into workloads, and the admission policies that fence the API server |
| `internal/api`, `proto/` | The tenant API, one core behind HTTP and gRPC |
| `internal/gate`, `internal/release` | The release gate and the Argo CD driver |
| `internal/audit`, `cmd/atlas-audit` | The ownership audit, written independently of the write path |
| `cmd/atlas-load`, `cmd/atlas-chaos` | The load generator and the fault injector |
| `deploy/` | Helm chart, Argo CD Application, Terraform for GKE, monitoring values |
| `evidence/` | Raw results, summaries and manifests |

## Running it

Locally on kind, with fake GPUs advertised on one worker:

```bash
docker build -t atlas:dev . && docker build -t atlas-workload:cpu workloads
./script/kind_up.sh
python3 script/e2e.py
```

The evidence runs use GKE (`script/gke_up.sh`), and every resource they
create is removed with `terraform destroy` and checked by
`script/gcp_leftovers.sh`.

Tests need Postgres, and the reconciler tests need a real API server:

```bash
export KUBEBUILDER_ASSETS=$(setup-envtest use 1.37.0 -p path)
go test -race ./...
```
