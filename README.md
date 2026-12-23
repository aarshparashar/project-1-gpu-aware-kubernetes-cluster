# GPU-Aware Kubernetes Cluster Simulator

A small, runnable model of how a GPU cluster scheduler works: tenants submit GPU jobs, a scheduler places them on GPU nodes under priority, fair-share and quota rules, and everything is observable through Prometheus and Grafana. No GPUs are needed. GPU nodes are simulated processes, so the whole thing runs on a laptop or in a Codespace.

**Scope note:** this is a learning and portfolio project about scheduling and operations, not a replacement for the Kubernetes scheduler or NVIDIA's device plugin.

## Architecture

```
 tenants ──HTTP──▶ ┌────────────────────────┐ ◀──heartbeat / poll / complete── worker (a100)
                   │      control plane     │ ◀──────────────────────────────── worker (h100)
                   │  API + state + loop    │ ◀──────────────────────────────── worker (t4)
                   └───────────┬────────────┘
                               │ /metrics
                          Prometheus ──▶ Grafana
```

| Component | Path | Job |
|---|---|---|
| Control plane | [control_plane/](control_plane) | REST API, admission control, the scheduling loop, `/metrics` |
| State | [internal/cluster/](internal/cluster) | Thread-safe store for jobs, nodes and quotas. Re-validates every placement under a lock |
| Scheduler | [internal/scheduler/](internal/scheduler) | Pure function: cluster snapshot in, placements out |
| Metrics | [internal/metrics/](internal/metrics) | Prometheus collectors |
| Worker simulator | [worker/](worker) | Fake GPU node: heartbeats, "runs" jobs, reports completion |

## Scheduling model

Each cycle (every second) the control plane first requeues jobs from dead nodes, then asks the scheduler for placements.

1. **Order.** Highest `priority` first. Ties go to the tenant with the fewest GPUs currently allocated (fair share, recomputed after every placement so one tenant cannot drain the queue), then the oldest job.
2. **Filter nodes.** Node must be healthy, match `gpu_type` if the job asks for one, and have enough free GPUs and memory.
3. **Pick a node.** Best-fit bin packing: choose the node left with the fewest free GPUs, which keeps whole nodes free for big jobs.
4. **Backfill.** A job that fits nowhere is skipped so smaller jobs behind it can still run.
5. **Quota.** A tenant never runs more GPUs than its quota (default 8, change with `PUT /api/v1/tenants/{tenant}/quota`). A job asking for more than the quota is rejected at submission (HTTP 403).
6. **Failure handling.** A node that misses heartbeats for `NODE_TIMEOUT` (default 15s) is unhealthy and its running jobs go back to the queue.

The control plane keeps state in memory, so it runs as a single replica. Restarting it loses state.

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/jobs` | Submit a job: `id`, `tenant`, `priority`, `gpu_req`, `memory_req` (GiB), `gpu_type` (optional), `duration_seconds` |
| `GET` | `/api/v1/jobs?status=&node=` | List jobs |
| `GET` | `/api/v1/jobs/{id}` | One job |
| `PUT` | `/api/v1/jobs/{id}/assign` | Manual placement `{"node_id": "..."}` |
| `POST` | `/api/v1/jobs/{id}/complete` | Used by workers |
| `POST` | `/api/v1/nodes/register` | Node registration and heartbeat |
| `GET` | `/api/v1/nodes`, `/api/v1/nodes/{id}/jobs` | Nodes and the jobs running on one |
| `GET` / `PUT` | `/api/v1/tenants`, `/api/v1/tenants/{tenant}/quota` | Quota usage and limits |
| `GET` | `/health`, `/metrics` | Probes and Prometheus |

## Run it

Everything below is meant to run on Linux with Docker. In a GitHub Codespace, [.devcontainer/](.devcontainer) installs Go, Docker, kubectl and kind for you.

```bash
make test           # unit tests with the race detector

# Option A: Docker Compose (control plane, 3 workers, Prometheus, Grafana)
make compose-up
make smoke          # end-to-end check
make load           # generate a multi-tenant workload
make compose-down

# Option B: a real Kubernetes cluster with kind
make kind-up        # cluster + images + manifests
make smoke
make kind-down
```

Endpoints: control plane `localhost:8080`, Prometheus `localhost:9090`, Grafana `localhost:3000` (no login, dashboard "GPU-Aware Cluster"). The Grafana and Prometheus stack is part of the Compose setup only.

## Observability

| Metric | Meaning |
|---|---|
| `gpu_queue_depth`, `gpu_jobs{status}` | Pending, running and completed jobs |
| `gpu_node_gpus_total`, `gpu_node_gpus_allocated` | Capacity and allocation per node |
| `gpu_node_utilization_ratio` | Utilization reported by the worker |
| `gpu_node_healthy` | 1 if the node is heartbeating |
| `gpu_tenant_gpus_allocated`, `gpu_tenant_gpu_quota` | Fair-share and quota view |
| `gpu_scheduling_latency_seconds` | Histogram: submit to start |
| `gpu_scheduler_cycle_duration_seconds` | Histogram: cost of one scheduling cycle |
| `gpu_jobs_submitted_total`, `_completed_total`, `_rejected_total{reason}`, `_requeued_total` | Flow counters |

Logs are structured JSON on stdout.

## Deploying to AWS

[deploy/terraform/](deploy/terraform) and [deploy/k8s/control-plane.yaml](deploy/k8s/control-plane.yaml) target EKS and ECR. They are scaffolding that has not been applied, and the ECR push step is not part of CI.

## CI

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs `go vet`, `go test -race`, a build, and then the Compose smoke test.
