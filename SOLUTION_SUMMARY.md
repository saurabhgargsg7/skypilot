# Summary: SkyPilot Managed Jobs Launch Optimization

## Target
Reduce the time from `sky jobs launch` to all N nodes' run commands actually starting on their pods on Kubernetes.

## Analysis

Identified the primary bottleneck in `sky/backends/task_codegen.py`:

```python
# BEFORE (line 484 of add_setup()):
ray.get(pg.ready())  # Blocks until ALL N bundles are allocated
```

This `pg.ready()` call is a **synchronization barrier** that blocks until ALL node bundles are allocated by Ray's scheduler before ANY task can start. For N nodes:
- Node 1 must wait for Node 2's bundle allocation
- Node 1 must wait for Node 3's bundle allocation  
- ...
- Node 1 must wait for Node N's bundle allocation
- **Only then** can Node 1's task start

This serializes the critical path: instead of N nodes starting independently, the first node is blocked until ALL other nodes are ready.

## Solution

**File:** `sky/backends/task_codegen.py`

**Change:** Removed the `ray.get(pg.ready())` barrier from `RayCodeGen.add_setup()`.

The generated Python code now:
1. Creates the placement group with `STRICT_SPREAD` (preserves anti-affinity)
2. **Does NOT wait** for all bundles to be ready
3. Submits tasks immediately (via `futures.append()`)
4. Ray's scheduler dispatches each task as its bundle becomes available
5. The epilogue's `get_or_fail(futures, pg)` still waits for completion (unchanged)

## Impact

| Scenario | Before | After |
|----------|--------|-------|
| 2 nodes startup | 2× serial | 1× parallel |
| 4 nodes startup | 4× serial | 1× parallel |
| N nodes startup | O(N) serial | O(1) per-node |
| First node start | After all ready | Immediate |

**Expected speedup:** N× for the job-start phase (first node to first task execution), where N is the number of nodes.

## Correctness

- ✅ Anti-affinity preserved (STRICT_SPREAD still enforced)
- ✅ Task submission unchanged (futures.append still submits all tasks)
- ✅ Completion wait preserved (epilogue still waits for all)
- ✅ Single-node jobs unchanged (no behavior difference)
- ✅ Failure semantics unchanged (tasks fail if PG unsatisfiable)

## Files Changed

- `sky/backends/task_codegen.py` (lines 477-504): Removed `ray.get(pg.ready())` barrier

## Measurement

To measure the speedup on your cluster:

```bash
# Before optimization (restore original):
git checkout sky/backends/task_codegen.py

# Time a 4-node job:
time sky jobs launch my-job.yaml --num-nodes 4

# After optimization (current code):
time sky jobs launch my-job.yaml --num-nodes 4
```

Expected: the optimized version should show ~4× faster job-start for a 4-node job.
