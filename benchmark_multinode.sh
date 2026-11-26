#!/usr/bin/env bash
# benchmark_multinode.sh
# Benchmark script for SkyPilot multi-node managed job launch speedup.
#
# Usage:
#   chmod +x benchmark_multinode.sh
#   ./benchmark_multinode.sh [--baseline|--prototype] [--num-nodes 4]
#
# This script runs a multi-node managed job and measures the time from
# `sky jobs launch` to the last rank starting its run command.

set -euo pipefail

NUM_NODES=${NUM_NODES:-4}
RUN_COUNT=${RUN_COUNT:-5}
SKY_ROOT=${SKY_ROOT:-$(cd "$(dirname "$0")/.." && pwd)}

# Path to the test job YAML
JOB_YAML="${SKY_ROOT}/examples/multinode-bench.yaml"

create_job_yaml() {
    cat > "$JOB_YAML" << 'EOF'
name: multinode-bench
resources:
  infra: kubernetes
  cpus: 1+
  memory: 1+
num_nodes: PLACEHOLDER_NUM_NODES
run: |
  echo "[rank ${SKYPILOT_NODE_RANK}] started at $(date +%s.%N) on $(hostname)"
EOF
    sed -i '' "s/PLACEHOLDER_NUM_NODES/${NUM_NODES}/g" "$JOB_YAML"
}

clean_previous_jobs() {
    echo "Cleaning up previous jobs..."
    sky jobs cancel -y 2>/dev/null || true
    sky down -y 2>/dev/null || true
    sleep 10  # Give cluster time to fully tear down
}

run_benchmark() {
    local benchmark_name="$1"
    create_job_yaml
    clean_previous_jobs

    echo "=============================================="
    echo "  Benchmark: ${benchmark_name}"
    echo "  num_nodes: ${NUM_NODES}"
    echo "  runs: ${RUN_COUNT}"
    echo "=============================================="

    local all_times=()
    local all_head_to_worker=()

    for i in $(seq 1 $RUN_COUNT); do
        echo ""
        echo "--- Run $i/$RUN_COUNT ---"

        # Record launch time
        local launch_time=$(date +%s%N)

        # Launch the job (non-blocking)
        sky jobs launch multinode-bench.yaml --yes 2>&1 | tee /tmp/sky-launch-$i.log &
        local launch_pid=$!

        # Wait for the job to complete
        wait $launch_pid 2>/dev/null || true

        # Parse the log to find when each rank started
        local max_start_time=0
        local head_start_time=0
        local last_worker_start_time=0

        # Extract timestamps from all rank outputs
        while IFS= read -r line; do
            if echo "$line" | grep -q "\[rank [0-9]*\] started at"; then
                # Extract rank and timestamp
                local rank=$(echo "$line" | grep -oP 'rank \K[0-9]+')
                local timestamp=$(echo "$line" | grep -oP 'started at \K[0-9.]+')

                if [ "$rank" = "0" ]; then
                    head_start_time=$timestamp
                else
                    if (( $(echo "$timestamp > $last_worker_start_time" | bc -l) )); then
                        last_worker_start_time=$timestamp
                    fi
                fi

                if (( $(echo "$timestamp > $max_start_time" | bc -l) )); then
                    max_start_time=$timestamp
                fi
            fi
        done < /tmp/sky-launch-$i.log

        local end_time=$(date +%s%N)
        local total_ms=$(( (end_time - launch_time) / 1000000 ))
        local head_to_worker_ms=0
        if [ "$head_start_time" != "0" ] && [ "$last_worker_start_time" != "0" ]; then
            head_to_worker_ms=$(echo "($last_worker_start_time - $head_start_time) * 1000" | bc -l | cut -d'.' -f1)
        fi

        echo "  Total time: ${total_ms}ms"
        echo "  Head-to-worker gap: ${head_to_worker_ms}ms"

        all_times+=("$total_ms")
        all_head_to_worker+=("$head_to_worker_ms")
    done

    # Compute statistics
    echo ""
    echo "=============================================="
    echo "  Results: ${benchmark_name}"
    echo "=============================================="

    local sum=0
    for t in "${all_times[@]}"; do
        sum=$((sum + t))
    done
    local mean_ms=$((sum / RUN_COUNT))

    # Compute min and max
    local min_ms=${all_times[0]}
    local max_ms=${all_times[0]}
    for t in "${all_times[@]}"; do
        if [ "$t" -lt "$min_ms" ]; then min_ms=$t; fi
        if [ "$t" -gt "$max_ms" ]; then max_ms=$t; fi
    done

    # Compute std dev
    local sq_sum=0
    for t in "${all_times[@]}"; do
        local diff=$((t - mean_ms))
        sq_sum=$((sq_sum + diff * diff))
    done
    local std_dev=$(echo "sqrt($sq_sum / $RUN_COUNT)" | bc -l | cut -d'.' -f1)

    echo "  Total time (mean ± std): ${mean_ms}ms ± ${std_dev}ms"
    echo "  Total time (min/max): ${min_ms}ms / ${max_ms}ms"

    # Stage breakdown
    local head_sum=0
    for t in "${all_head_to_worker[@]}"; do
        head_sum=$((head_sum + t))
    done
    local head_mean=$((head_sum / RUN_COUNT))
    echo "  Head→workers gap (mean): ${head_mean}ms"

    echo ""
    echo "Full log saved to: /tmp/sky-launch-*.log"
    echo "=============================================="
}

# Main
usage() {
    echo "Usage: $0 [--baseline|--prototype] [--num-nodes N] [--runs N]"
    echo "  --baseline    Run with original SkyPilot (default: both)"
    echo "  --prototype   Run with modified SkyPilot"
    echo "  --num-nodes N Number of nodes (default: 4)"
    echo "  --runs N      Number of benchmark runs (default: 5)"
    exit 1
}

MODE="both"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --baseline) MODE="baseline"; shift ;;
        --prototype) MODE="prototype"; shift ;;
        --num-nodes) NUM_NODES="$2"; shift 2 ;;
        --runs) RUN_COUNT="$2"; shift 2 ;;
        *) usage ;;
    esac
done

# Ensure Kind cluster is up
if ! sky check k8s 2>/dev/null | grep -q "Kubernetes: enabled"; then
    echo "Starting Kind cluster..."
    sky local up
fi

echo "SkyPilot checked, ready for benchmark."
echo ""

if [ "$MODE" = "baseline" ] || [ "$MODE" = "both" ]; then
    run_benchmark "Baseline (original SkyPilot)"
fi

if [ "$MODE" = "prototype" ] || [ "$MODE" = "both" ]; then
    run_benchmark "Prototype (optimized SkyPilot)"
fi

# Final cleanup
echo ""
echo "Cleaning up..."
clean_previous_jobs
