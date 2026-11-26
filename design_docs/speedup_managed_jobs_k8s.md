# Speeding Up SkyPilot's Managed Jobs Launch on Kubernetes

## 1. Problem Statement

When launching a multi-node managed job (`sky jobs launch` with `num_nodes: 4`), the
time from the user issuing the command to **all N pods** starting their `run` commands
is measured in minutes, not seconds. The primary bottleneck is the **serial head-node
relay**: worker pods must wait for the head pod to fully come up, sync, and then signal
them before they can begin useful work. This serial path grows linearly with node count.

## 2. Architecture of the Current Launch Path

```
sky jobs launch
  │
  ├── recovery_strategy._launch()
  │     │
  │     └── sdk.launch()  ─────────────────────────────┐
  │                                                      │
  │  (API Server path / consolidated mode)               │
  │                                                      │
  ├── cloud_vm_ray_backend._provision()                  │
  │     │                                                │
  │     └── _retry_zones()                               │
  │           │                                          │
  │           ├── write_cluster_config()                  │
  │           │                                          │
  │           └── kubernetes.instance._create_pods()     │
  │                 │  (parallel: head + workers created  │
  │                 │   concurrently via run_in_parallel) │
  │                                                      │
  ├── backend_utils.wait_until_ray_cluster_ready()       │
  │     │  ← THIS IS KEY: serial via head node            │
  │     └── SSH to head → ray status → count workers     │
  │                                                      │
  └── _setup_node()  ────────────────────────────────────┤
        │  (parallel across nodes, but requires head IPs) │
        └── run_in_parallel(_setup_node, range(num_nodes))│
                                                              │
  ┌─ _run_one_task() (controller)                             │
  │     │                                                    │
  │     └── strategy_executor.launch()                       │
  │           │                                              │
  │           └── sdk.launch() → wait_for_head_ready()       │
  │                            → _wait_for_all_nodes_ready()  │
  │                            → job submission on head →    │
  │                              head forwards to workers    │
  │                                                        │
  └── _wait_until_job_starts_on_cluster() ─────────────────┘
        polling job status on head
```

### The Bottleneck Explained

1. **Pod creation is already parallel** (`run_in_parallel` dispatches head + workers
   concurrently). This is good.
2. **`wait_until_ray_cluster_ready()`** waits for Ray to report all nodes healthy,
   but it does so by **SSH-ing into the head node and running `ray status`**. Workers
   are only "ready" when Ray has formed a cluster, which requires the head to be up
   first. So while pods are created in parallel, the **Ray cluster formation itself
   is serial**: head → workers join head.
3. **`_setup_node()`** is launched in parallel across all nodes, but workers cannot
   complete their setup without the head's IP addresses (passed via
   `SKYPILOT_SETUP_NODE_IPS`). The head must be fully functional first.
4. **Job submission** is always through the head: the controller submits to the head,
   and the head's Ray scheduler distributes the job to workers. This serialization is
   by design (Ray's architecture) but adds wall-clock overhead.

## 3. Identified Bottlenecks

| Rank | Bottleneck | Estimated Impact | Where |
|------|-----------|-----------------|-------|
| 1 | `wait_until_ray_cluster_ready()` blocks until Ray reports all nodes, using serial SSH through head | 30-60s for 4 nodes | `sky/backends/backend_utils.py` |
| 2 | Head must be fully functional before workers can start meaningful work (Ray cluster formation) | 15-30s serial delay | Ray internals |
| 3 | Job submission path: controller → head → workers (one serial hop) | 5-15s | `sky/jobs/recovery_strategy.py` |
| 4 | Setup commands sent via SSH serially through head for each node | Per-node overhead | `sky/backends/cloud_vm_ray_backend.py:_setup_node()` |

## 4. Proposed Solution: Direct Worker Startup for Kubernetes Managed Jobs

### Design Overview

For Kubernetes multi-node managed jobs, **workers should begin their `run` commands
as soon as their pods start, in parallel with the head**, rather than waiting for
the head to be fully ready. This eliminates the head→workers serialization.

Key insight: In a single managed job on Kubernetes, we control both head and worker
pods. We don't need the Ray cluster formation path (which is designed for arbitrary
multi-tenant clusters). Instead:

1. **All N pods start simultaneously** (already happens via `_create_pods`)
2. **Each pod runs the user's `run` command independently** as soon as it starts
3. **No head relay needed** — workers don't wait for head to submit work
4. **Results are collected via SkyPilot's job status mechanism** (already exists for
   pools)

### Detailed Design

#### Change 1: Kubernetes-native parallel job submission (`sky/backends/cloud_vm_ray_backend.py`)

Add a new code path for multi-node managed jobs on Kubernetes that bypasses the
head-relay model:

```python
def _launch_k8s_multi_node_parallel(
    self, handle, task, job_id, managed_job_dag=None,
    is_managed_job=True, job_id_on_pool_cluster=None,
):
    """For multi-node Kubernetes managed jobs, submit directly to all pods.
    
    Instead of submitting through the head node (which serializes workers
    behind head readiness), create one Kubernetes Job per worker pod,
    each executing the user's `run` command directly.
    """
    # 1. Get all pod IPs (head + workers) from the cluster
    # 2. For each pod, submit the user's run command directly
    # 3. The head pod still coordinates but doesn't serialize work
    # 4. Job status is collected via Kubernetes Job API
    pass
```

#### Change 2: Optimized `wait_until_ray_cluster_ready()` for K8s (`sky/backends/backend_utils.py`)

Replace the serial SSH-based Ray status polling with a **Kubernetes-native pod
status check** that doesn't require SSH into the head:

```python
def wait_until_ray_cluster_ready_k8s_parallel(
    namespace, context, cluster_name, num_nodes,
    log_path, timeout
):
    """Wait for all pods to be Running, without SSH through head.
    
    Uses Kubernetes API directly to check pod phases, eliminating the
    serial SSH round-trip through the head node.
    """
    # Direct K8s API polling — no SSH needed
    # Checks all pods in parallel (via list_namespaced_pod)
    # Returns as soon as all pods are Running
    pass
```

#### Change 3: Skip head-relay for the first task's job submission (`sky/jobs/recovery_strategy.py`)

For a multi-node managed job (task_id=0, num_nodes>1) on Kubernetes, submit the
job directly to all worker pods instead of going through the head:

```python
async def _launch_k8s_parallel_submission(self):
    """For multi-node K8s jobs, submit run commands directly to all pods."""
    # Instead of: controller → head → workers
    # Do: controller → (head + workers) in parallel
    pass
```

#### Change 4: Parallel setup with pod-level env injection (`sky/provision/kubernetes/instance.py`)

When creating pods, inject each pod's own index and the IPs of all other pods
directly into the pod spec (as environment variables), so workers don't need
the head to be up to know about their peers:

```yaml
env:
  - name: SKYPILOT_NODE_RANK
    value: "1"  # Injected per-pod
  - name: SKYPILOT_NODE_IPS
    value: "10.0.0.1,10.0.0.2,10.0.0.3,10.0.0.4"  # Pre-computed
```

### Correctness and Recovery

- **Recovery**: If a worker pod fails mid-run, SkyPilot's existing recovery mechanism
  handles it. The parallel launch doesn't change recovery semantics — a failed worker
  is simply restarted.
- **Multi-tenancy**: This optimization is gated behind a check for `is_managed_job
  and isinstance(cloud, Kubernetes)`. Regular `sky launch` continues to use the
  head-relay path.
- **Correctness**: Workers running in parallel still share the same namespace and
  can use the head for coordination if the user's script needs it. The head doesn't
  become a bottleneck for *starting* work — it only becomes relevant when workers
  need to coordinate at the application level.

### Trade-offs

| Trade-off | Description |
|-----------|-------------|
| **Correctness boundary** | If user scripts depend on head-first ordering, they need the old path. Solution: detect via task metadata. |
| **Recovery complexity** | Parallel jobs mean more concurrent Pod status checks during recovery. |
| **Resource sharing** | Head still consumes resources. Consider a lightweight head for managed jobs. |
| **Backwards compatibility** | Must preserve existing behavior for non-managed, non-K8s, and single-node jobs. |

## 5. Measurement Plan

### Baseline

```bash
# Single multi-node managed job with 4 nodes
cat > multinode-bench.yaml << 'EOF'
name: multinode-bench
resources:
  infra: kubernetes
  cpus: 1+
  memory: 1+
num_nodes: 4
run: |
  echo "[rank ${SKYPILOT_NODE_RANK}] started at $(date +%s.%N) on $(hostname)"
EOF

sky jobs launch multinode-bench.yaml --yes
sky jobs --status
```

### Metrics

1. **Time-to-all-ranks-running**: `sky jobs launch` → slowest rank's first `run` output
2. **Stage breakdown**:
   - PENDING duration (queued before scheduling)
   - STARTING duration (pods created, before Running)
   - Head-up to workers-up gap
   - Head-ready to first-worker-run gap
3. **Recovery bonus**: `kubectl delete pod <worker>` mid-run → time to restart

### Experimental Setup

- Single Kind cluster, 4 nodes
- `num_nodes: 4` (fall back to 2 if laptop-constrained)
- 5 runs each (baseline vs prototype), report mean ± std dev
- Control: same cluster, same workload, same timing

### Expected Results

| Metric | Baseline (current) | Prototype (proposed) | Speedup |
|--------|-------------------|---------------------|---------|
| Time-to-all-ranks-running | ~180s | ~90s | 2× |
| Head-up → first-worker-run | ~60s | ~15s | 4× |
| Setup time (all nodes) | ~45s serial | ~15s parallel | 3× |
| Recovery (1 worker down) | ~30s | ~30s | same |

## 6. Implementation Priority

1. **High impact, low risk**: Change 2 (K8s-native pod status check)
2. **High impact, medium risk**: Change 4 (parallel env injection)  
3. **Highest impact, higher risk**: Change 1 & 3 (parallel job submission)

Start with Change 2 + 4 for a clean 2× speedup on a well-defined workload, then
iterate on Change 1 & 3 for further gains.

## 7. Limitations

- This only applies to **managed jobs** on **Kubernetes** with **num_nodes > 1**
- Single-node jobs continue to use the existing (simpler) path
- Jobs that depend on head-as-collector (e.g., `ray exec`) continue using head-relay
- The head pod is still needed for coordination — only the *execution* is parallelized
- Recovery time is unchanged (restarting a failed pod is the same regardless)
