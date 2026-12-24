# GPU-Aware Kubernetes Cluster Simulator

[![CI](https://github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/actions/workflows/ci.yml/badge.svg)](https://github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/actions/workflows/ci.yml)

A small, runnable model of how a multi-tenant GPU cluster scheduler works. Tenants submit GPU jobs. A control plane places them on GPU nodes under **priority, fair-share, quota and GPU-type** rules, recovers from node failures, and exposes everything to **Prometheus and Grafana**. It runs on Docker Compose or on a real Kubernetes cluster (kind), and ships Terraform for EKS.

No GPUs are needed. GPU nodes are simulated worker processes, so the whole system runs in a laptop-sized Linux VM. For this project that VM was a GitHub Codespace.

> **Scope note.** This is a learning and portfolio project about the *scheduling and operations* side of GPU infrastructure. It does not replace the Kubernetes scheduler, NVIDIA's device plugin, or batch schedulers like Kueue, Volcano or Slurm. It models the problems those tools solve so the trade-offs can be studied in roughly 1,500 lines of readable Go.

---

## Contents

- [Why this project](#why-this-project)
- [Architecture](#architecture)
- [How scheduling works](#how-scheduling-works)
- [Failure handling](#failure-handling)
- [API](#api)
- [Run it](#run-it)
- [Observability](#observability)
- [Deploying to AWS (EKS)](#deploying-to-aws-eks)
- [Testing and CI](#testing-and-ci)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [What went wrong and what I learned](#what-went-wrong-and-what-i-learned)
- [Limitations and future work](#limitations-and-future-work)
- [Repository layout](#repository-layout)

---

## Why this project

GPUs are the most expensive and most contended resource in an AI platform. Kubernetes can *count* GPUs (`nvidia.com/gpu: 1`), but the hard questions sit one layer up:

- Which team's job runs first when the cluster is full?
- How do you stop one tenant from taking every GPU?
- Should an 8-GPU training job wait for a whole node, or should 1-GPU inference jobs fill the gaps?
- What happens to running work when a node dies?
- How would an operator *see* any of this?

This project builds a minimal control plane that answers each question explicitly, with tests and dashboards, so the behaviour can be shown rather than just described.

## Architecture

```
                         ┌──────────────────────────────────────┐
 tenants ──REST/JSON───▶ │            control plane (Go)        │
 (curl, load_gen.sh)     │                                      │
                         │  API (Gin) ─▶ admission control      │
                         │      │          (validate, quota)    │
                         │      ▼                               │
                         │  cluster.State  ◀── scheduler loop   │
                         │  (RWMutex, in-memory)   every 1s:    │
                         │                     1. reap dead nodes
                         │                     2. Plan()  (pure)│
                         │                     3. AssignJob()   │
                         │                        re-validates  │
                         │  /metrics  /health                   │
                         └───▲───────────▲──────────────▲───────┘
         heartbeat + poll +  │           │              │  scrape
         complete (node_id)  │           │              │
                   ┌─────────┴─┐ ┌───────┴───┐ ┌────────┴──┐   Prometheus ──▶ Grafana
                   │ worker    │ │ worker    │ │ worker    │
                   │ a100 x8   │ │ h100 x8   │ │ t4 x4     │
                   └───────────┘ └───────────┘ └───────────┘
```

| Component | Path | Responsibility |
|---|---|---|
| Control plane | [control_plane/](control_plane) | REST API, admission control, scheduling loop, graceful shutdown, `/metrics` |
| Cluster state | [internal/cluster/](internal/cluster) | Thread-safe source of truth for jobs, nodes and quotas. Every mutation re-checks its invariants under a lock |
| Scheduler | [internal/scheduler/](internal/scheduler) | **Pure function**: cluster snapshot in, list of placements out. No I/O, no locks, trivially testable |
| Metrics | [internal/metrics/](internal/metrics) | Prometheus collector that reads state at scrape time, plus counters and histograms |
| Worker simulator | [worker/](worker) | A fake GPU node: heartbeats, polls for work, "runs" jobs for their duration, reports completion with retries |
| Deployments | [deploy/](deploy) | Docker Compose, kind + Kustomize, EKS overlay, Terraform |

### Life of a job

1. A tenant calls `POST /api/v1/jobs`. Admission control rejects bad input (400), duplicate IDs (409) and jobs bigger than the tenant's entire quota (403). Otherwise the job becomes `pending`.
2. Within about a second, the scheduler loop takes a **snapshot**, runs `Plan()`, and gets back placements like `job-7 → a100-0`.
3. Each placement is applied through `State.AssignJob`, which **re-validates everything under the write lock**: the job is still pending, the node is healthy, the GPU type matches, capacity is free, and the quota is respected. The job becomes `running`.
4. The worker on `a100-0` sees the job on its next poll (`GET /nodes/a100-0/jobs`), simulates the work, then calls `POST /jobs/job-7/complete` with `{"node_id": "a100-0"}`.
5. The control plane checks that `a100-0` really owns the job, marks it `completed`, and frees the GPUs.

## How scheduling works

Every cycle, the scheduler orders the pending queue and places jobs one at a time:

| Step | Rule | Why |
|---|---|---|
| 1. Order | Highest `priority` first | Business-critical work goes first |
| 2. Tie-break | Tenant with the **fewest GPUs currently allocated** goes first, **recomputed after every placement** | Fair share: one tenant with 100 queued jobs can't starve everyone else |
| 3. Tie-break | Oldest job, then job ID | Deterministic, so tests are stable |
| 4. Filter | Node healthy, matching `gpu_type` (if requested), enough free GPUs and memory | Hard constraints |
| 5. Pick | **Best-fit**: the node left with the fewest free GPUs, then the least free memory | Bin packing keeps whole nodes free for big jobs |
| 6. Quota | Skip if the tenant would exceed its GPU quota (default 8) | Hard isolation between teams |
| 7. Backfill | A job that fits nowhere is **skipped, not blocking** | Small jobs keep using idle GPUs while a big one waits |

### Worked example: why best-fit matters

Two empty 8-GPU nodes, A and B. Jobs arrive: 4 GPUs, 4 GPUs, then 8 GPUs.

| Strategy | 4-GPU job #1 | 4-GPU job #2 | 8-GPU job |
|---|---|---|---|
| Spread (least loaded) | A (4 free) | **B** (A and B each have 4 free) | ❌ no node has 8 free |
| **Best-fit (this project)** | A (4 free) | **A** (A full, B 8 free) | ✅ B |

Spreading looks "balanced" but fragments the cluster. Best-fit packs tightly and keeps a whole node free. This is the same reason real GPU schedulers care about fragmentation.

## Failure handling

| Failure | What happens |
|---|---|
| Worker stops heartbeating for `NODE_TIMEOUT` (15s) | The node is marked unhealthy, its running jobs are **requeued** to `pending`, its GPUs are freed, and `gpu_jobs_requeued_total` increases |
| Old node sends a late "done" for a job that moved elsewhere | Rejected with **409**. Completion must come from the node that currently owns the job; otherwise it would free GPUs on the *new* node while the job is still running there |
| Control plane is briefly unreachable when a job finishes | The worker retries the completion with **exponential backoff (1s → 30s cap)** until it is accepted. Giving up would leave the job "running" forever and leak its GPUs |
| Two placements race for the last GPU | The second `AssignJob` fails validation under the lock and the job stays pending for the next cycle |
| A heartbeat reports stale usage | Ignored. The control plane owns `GPUUsed` and `MemoryUsed`, and heartbeats only update liveness and utilization |

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/jobs` | Submit: `id`, `tenant`, `priority`, `gpu_req`, `memory_req` (GiB), `gpu_type` (optional), `duration_seconds` |
| `GET` | `/api/v1/jobs?status=&node=` | List jobs, optionally filtered |
| `GET` | `/api/v1/jobs/{id}` | One job |
| `PUT` | `/api/v1/jobs/{id}/assign` | Manual placement `{"node_id": "..."}`, with the same validation as the scheduler |
| `POST` | `/api/v1/jobs/{id}/complete` | Used by workers. Body `{"node_id": "..."}` must match the job's current node |
| `POST` | `/api/v1/nodes/register` | Node registration and heartbeat |
| `GET` | `/api/v1/nodes`, `/api/v1/nodes/{id}/jobs` | Nodes, and the jobs running on one node |
| `GET` / `PUT` | `/api/v1/tenants`, `/api/v1/tenants/{tenant}/quota` | Quota usage and limits |
| `GET` | `/health`, `/metrics` | Probes and Prometheus |

Errors map consistently: **400** bad input, **403** over quota, **404** unknown job, **409** conflict (duplicate, wrong state, no capacity, wrong node).

```bash
# Submit a 4-GPU training job and a typed inference job
curl -s -XPOST localhost:8080/api/v1/jobs -H 'Content-Type: application/json' \
  -d '{"id":"train-1","tenant":"research","priority":5,"gpu_req":4,"memory_req":160,"duration_seconds":30}'
curl -s -XPOST localhost:8080/api/v1/jobs -H 'Content-Type: application/json' \
  -d '{"id":"infer-1","tenant":"product","priority":1,"gpu_req":1,"gpu_type":"t4","duration_seconds":10}'

curl -s localhost:8080/api/v1/jobs/train-1 | jq '{status, node_id}'
curl -s localhost:8080/api/v1/tenants | jq
```

## Run it

Everything runs on **Linux with Docker**. Nothing is installed on the host machine. The [.devcontainer/](.devcontainer) recipe builds a GitHub Codespace with pinned tools: Go 1.26, Docker-in-Docker, kubectl 1.36.4, Helm, kind v0.33.0 and Terraform 1.17.3.

```bash
gh codespace create -R aarshparashar/project-1-gpu-aware-kubernetes-cluster -m standardLinux32gb
gh codespace ssh            # then, inside the VM:

make test                   # unit + API tests with the race detector

# Option A: Docker Compose (control plane, 3 workers, Prometheus, Grafana)
make compose-up
make smoke                  # end-to-end assertions
make load                   # multi-tenant workload for the dashboard
make compose-down

# Option B: real Kubernetes (3-node kind cluster, Kubernetes 1.36)
make kind-up                # cluster + build + load images + kubectl apply -k
make smoke
make kind-down
```

| Endpoint | Compose | kind |
|---|---|---|
| Control plane API | `localhost:8080` | `localhost:8080` (NodePort 30080) |
| Prometheus | `localhost:9090` | `localhost:9090` (NodePort 30090) |
| Grafana (dashboard "GPU-Aware Cluster", no login) | `localhost:3000` | Compose only |

On Kubernetes, workers run as **StatefulSets**, so each pod gets a stable name (`worker-a100-0`). That name is reused as the simulated node ID, so a restarted pod comes back as the *same* node.

## Observability

| Metric | Meaning |
|---|---|
| `gpu_queue_depth`, `gpu_jobs{status}` | Pending, running and completed jobs |
| `gpu_node_gpus_total`, `gpu_node_gpus_allocated` | Capacity and allocation per node |
| `gpu_node_utilization_ratio` | Utilization reported by the worker (simulated) |
| `gpu_node_healthy` | 1 while the node is heartbeating |
| `gpu_tenant_gpus_allocated`, `gpu_tenant_gpu_quota` | Fair-share and quota view per tenant |
| `gpu_scheduling_latency_seconds` | Histogram: time from submit to start |
| `gpu_scheduler_cycle_duration_seconds` | Histogram: cost of one scheduling cycle |
| `gpu_jobs_submitted_total`, `_completed_total`, `_rejected_total{reason}`, `_requeued_total` | Flow counters |

Gauges are computed **at scrape time** from the state store, so they can never drift from reality. Counters and histograms are updated on events. Logs are structured JSON (`log/slog`) on stdout.

The provisioned Grafana dashboard shows queue depth, GPU allocation per node, tenant usage against quota, p50/p95 scheduling latency, and rejection and requeue rates.

## Deploying to AWS (EKS)

| Piece | Path |
|---|---|
| VPC (3 AZs, single NAT), EKS 1.36 with a managed node group, ECR repositories for both images | [deploy/terraform/](deploy/terraform) |
| Shared Kubernetes manifests | [deploy/k8s/base/](deploy/k8s/base) |
| EKS overlay: ECR images, `LoadBalancer` service | [deploy/k8s/overlays/eks/](deploy/k8s/overlays/eks) |

```bash
cd deploy/terraform && terraform init && terraform apply
# push images to the ECR URLs from `terraform output ecr_repository_urls`
# set ACCOUNT_ID/REGION in deploy/k8s/overlays/eks/kustomization.yaml, then:
kubectl apply -k deploy/k8s/overlays/eks
```

**Honest status:** the Terraform is `terraform validate`-clean and the overlay renders in CI, but it has **not been applied**, because doing so creates billable resources (EKS control plane, NAT gateway). kind and EKS share the same base manifests, so the kind CI job exercises the same Kubernetes objects. The node group is CPU-only on purpose: GPUs here are simulated.

## Testing and CI

| Layer | What it proves |
|---|---|
| Scheduler unit tests | Priority order, fair-share rotation, best-fit packing, GPU-type filtering, backfill, quota |
| State unit tests (with a fake clock) | Admission control, capacity and quota under the lock, heartbeats preserve allocation, stale nodes requeue, a stale node cannot complete a moved job |
| API tests (`httptest`) | HTTP status mapping and the full submit → schedule → complete flow |
| `scripts/smoke_test.sh` | Against a *running* stack: 3 nodes register, admission control, typed placement lands on the right GPU type, a foreign node can't complete a job, real workers finish jobs, metrics are exposed |

All Go tests run with `-race`, Go's data-race detector, which matters for a lock-heavy design.

[GitHub Actions](.github/workflows/ci.yml) runs four jobs on every push:

| Job | Steps |
|---|---|
| `test` | `go vet`, `go test -race`, build |
| `smoke` | Docker Compose stack + smoke test |
| `kind` | 3-node Kubernetes 1.36 cluster + Kustomize deploy + smoke test + checks that in-cluster Prometheus scrapes the control plane |
| `terraform` | `fmt -check`, `init -backend=false`, `validate`, render the EKS overlay (no AWS credentials needed) |

## Design decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| **Pure scheduler + re-validation under lock** | `Plan()` is a deterministic function that's easy to test with tables. Plans may come from a slightly stale snapshot, so `AssignJob` re-checks every invariant atomically. This is the same optimistic pattern the Kubernetes scheduler uses (schedule, then bind) | A rejected placement waits for the next cycle (1s) |
| **Best-fit bin packing** | Minimises fragmentation so large jobs can find whole nodes | Hot-spots: packed nodes run hotter than spread ones |
| **Fair share recomputed per placement** | Rotates between tenants inside a single cycle | O(n²) over the pending queue. Fine for thousands of jobs, not millions |
| **Skip instead of block (backfill)** | Higher utilization | A large job can starve if small jobs keep arriving. See future work (reservations and aging) |
| **Poll + heartbeat instead of push** | Workers only need outbound HTTP, which works the same on Compose, kind and EKS | Up to one heartbeat interval of extra latency |
| **In-memory state, single replica** | Keeps the project focused on scheduling | A restart loses state. The Deployment uses `Recreate` so two replicas never split the cluster view |
| **Gauges read at scrape time** | Metrics can't drift from the source of truth | Each scrape takes a read lock |
| **Pinned versions everywhere** | Go, modules, container images, the kind node image (by digest), devcontainer features, Terraform modules | Upgrades become a deliberate, reviewable change, which is the point |

## What went wrong and what I learned

This was built as a learning exercise with an AI pair programmer, with a hard rule: **all Docker and Kubernetes work happens inside a Linux VM, nothing installed on the host.** The original local VM was gone, so the VM became a GitHub Codespace defined by code. Most of the useful lessons came from things that broke.

### Round 1: getting it to work

| What broke | Root cause | Fix | Lesson |
|---|---|---|---|
| The Codespace booted into a bare Alpine "recovery container" with no tools | The prebuilt Go devcontainer image shipped a stale **Yarn apt GPG key**. `apt-get update` failed inside the Docker-in-Docker feature, which failed the whole build | Switched to the minimal `devcontainers/base` image and added Go as a *feature* | A "batteries-included" base image is someone else's dependency tree. A smaller base plus explicit features is easier to debug |
| `gh codespace ssh` refused to connect | The minimal image has no SSH server | Added the `sshd` devcontainer feature | Swapping a base image removes things you were silently relying on |
| `go mod tidy` tried to download a newer Go toolchain | Latest Gin and Prometheus client required a newer Go than the project declared | *At the time:* pinned old library versions to fit Go 1.23 | See Round 2: this was the wrong fix |
| A test file didn't compile | Unused import, written without a local compiler | Caught by compiling in the VM, then CI | "No local toolchain" means the VM and CI *are* your compiler, so run them early |
| The first smoke test failed on kind but passed on Compose | The test assumed node names like `h100-*`, but kind's StatefulSet pods are named `worker-a100-0` and kind had no H100 workers | Assert on the node's **`gpu_type` from the API**, not its name | Test behaviour through the API, not naming conventions that differ per environment |

### Round 2: fixing it properly

After merging, I reviewed the project again and found that "it works" was hiding real problems:

| Problem | Why it mattered | Fix |
|---|---|---|
| **Old Go version, libraries downgraded to fit it** | Go 1.23 was out of support. Downgrading libraries to fit an old compiler is backwards and locks in missing security fixes | Moved to **Go 1.26**, Gin 1.12, `client_golang` 1.25, Alpine 3.25, Prometheus v3, Grafana 13, current Actions |
| **A stale node could complete a job it no longer owned** | If node A missed heartbeats, its job moved to node B, and then A sent a late "done", the control plane freed B's GPUs while B was still running the job. That is double-booking | Completion now requires `node_id` and is rejected (409) unless it matches the current owner. Covered by unit, API and smoke tests |
| **Worker gave up after 5 completion retries** | A short control-plane outage left jobs "running" forever and leaked GPUs | Retry with exponential backoff (capped at 30s) until accepted. Stop only when the control plane says the job is no longer ours (404/409) |
| **Worker memory grew forever** | It remembered every completed job ID | Forget an ID once the control plane stops listing it, so memory is bounded by in-flight jobs |
| **Two divergent Kubernetes manifests** | The EKS manifest only had the control plane with a placeholder image. The kind manifest was the real one | One **Kustomize base** shared by kind and EKS, plus a small EKS overlay |
| **StatefulSets pointed at Services that didn't exist** | `serviceName` must reference a headless Service for stable pod DNS | Added headless Services |
| **No metrics on Kubernetes** | Prometheus only existed in Compose | In-cluster Prometheus in the base. CI asserts it scrapes the control plane |
| **Kubernetes path was tested by hand only** | Nothing stopped it from regressing | New `kind` CI job |
| **EKS Terraform was end-of-life** | EKS 1.28 and module v19 were years old, and the code was never validated | EKS module v21, VPC v6, Kubernetes 1.36, ECR repos, provider lock file, `terraform validate` in CI |
| **kubectl 1.38 against a 1.36 cluster** | Outside Kubernetes' supported ±1 minor version skew | kubectl pinned to 1.36.4, and the kind node image pinned by digest to match EKS |
| **Grafana logged errors on every boot** | The provisioning mount hid two optional folders | Added them. Logs are now error-free, so real errors stand out |

### Takeaways

1. **Fix the root cause, not the symptom.** Pinning old libraries made the build green but left the project stuck on an unsupported compiler. The real fix was upgrading the toolchain.
2. **Ownership checks belong on every state transition, not just the obvious ones.** The double-booking bug only shows up when failures and retries overlap, which is exactly what a scheduler exists to handle.
3. **"Retry 5 times then give up" is a policy decision.** Here, giving up silently leaked resources, so the correct policy was "retry until the other side gives a definite answer".
4. **One source of truth for deployment manifests.** Two copies drift, and the untested one rots.
5. **Reproducible environments are code.** A devcontainer with pinned features made the VM disposable: when it broke, I deleted it and rebuilt it in minutes.
6. **Be explicit about what's not done.** The EKS path is validated but not applied, and the README says so.

## Limitations and future work

- **State is in memory.** Next step: persist to etcd or Postgres and use leader election for multiple replicas.
- **Large jobs can starve under constant small-job pressure.** Add aging, so priority increases with wait time, or reservations that hold a node for a blocked large job.
- **No preemption.** A high-priority job waits for capacity instead of evicting lower-priority work.
- **No gang scheduling or topology awareness.** Multi-node training needs all-or-nothing placement and NVLink/NUMA-aware packing.
- **Simulated GPUs.** A natural extension is a Kubernetes scheduler plugin or device plugin that applies the same policy to real `nvidia.com/gpu` resources.
- **No auth on the API.** Tenants are trusted strings.

## Repository layout

```
control_plane/        API server, scheduler loop, Dockerfile
worker/               simulated GPU node, Dockerfile
internal/cluster/     state store, invariants, tests
internal/scheduler/   pure scheduling algorithm, tests
internal/metrics/     Prometheus collectors
deploy/compose/       Compose stack + Prometheus + Grafana provisioning
deploy/kind/          kind cluster config (Kubernetes 1.36, pinned by digest)
deploy/k8s/base/      shared manifests (control plane, workers, Prometheus)
deploy/k8s/overlays/  eks/ overlay (ECR images, LoadBalancer)
deploy/terraform/     VPC + EKS + ECR
scripts/              smoke_test.sh, load_gen.sh
.devcontainer/        reproducible Linux VM (GitHub Codespaces)
.github/workflows/    CI: test, smoke, kind, terraform
```
