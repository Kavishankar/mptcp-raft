#!/bin/bash
# Run the Raft fault matrix: faults x targets x transports x election
# timeouts x repeats. Each run recreates the cluster, warms up, applies one
# fault to the target's path, clears it, lets the cluster recover, and saves
# all node logs plus the fault timing.
#
# usage: scripts/experiment.sh [--smoke] [--out DIR] [--reps N]
#   --smoke   1 repeat, every phase 1/3 as long (default out: results-smoke)
#
# Results: OUT/<transport>_<timeout>_<fault>_<target>/rep<N>/{logs.jsonl,meta.json}
# A run whose meta.json exists is skipped, so an interrupted matrix resumes.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_FILE=docker-compose.raft.yml
# Log compaction is off for experiments (user decision); it is covered by the
# in-memory tests. Override with SNAPSHOT_EVERY=N.
export SNAPSHOT_EVERY=${SNAPSHOT_EVERY:-0}

out=results reps=3 scale=1
while [ $# -gt 0 ]; do
    case "$1" in
        --smoke) out=results-smoke reps=1 scale=3 ;;
        --out)   out=$2; shift ;;
        --reps)  reps=$2; shift ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
    shift
done

warmup=$((20 / scale)) fault_len=$((20 / scale)) recover=$((20 / scale))
transports=${TRANSPORTS:-"mptcp tcp"}
timeouts=${TIMEOUTS:-"150-300 500-1000 1000-2000"}
faults=${FAULTS:-"delay loss blackhole linkdown partition"}
targets=${TARGETS:-"leader follower"}
ctl=scripts/pathctl.sh

now() { date -u +%Y-%m-%dT%H:%M:%S.%NZ; }
# CLOCK_MONOTONIC seconds: the same clock the nodes stamp as "mono" (shared
# kernel). The wall clock on this host is stepped, so intervals use this.
mono() { python3 -c 'import time; print(f"{time.clock_gettime(time.CLOCK_MONOTONIC):.6f}")'; }

reset_paths() {
    for p in path_a path_b; do
        $ctl all $p clear >/dev/null 2>&1 || true
        $ctl all $p up >/dev/null 2>&1 || true
    done
}

# current_leader: node of the most recent "leader" event across all nodes
# (latest by the monotonic stamp, not the stepped wall clock).
current_leader() {
    docker compose logs --no-log-prefix 2>/dev/null | grep '"msg":"leader"' | python3 -c '
import json, sys
best = max((json.loads(l) for l in sys.stdin), key=lambda e: e["mono"], default=None)
print(best["node"] if best else "")'
}

apply_fault() { # fault target
    case "$1" in
        delay)     $ctl "$2" path_a delay 200ms ;;
        loss)      $ctl "$2" path_a loss 30% ;;
        blackhole) $ctl "$2" path_a blackhole ;;
        linkdown)  $ctl "$2" path_a down ;;
        partition) $ctl "$2" path_a blackhole; $ctl "$2" path_b blackhole ;;
    esac >/dev/null
}

clear_fault() { # fault target
    case "$1" in
        linkdown)  $ctl "$2" path_a up ;;
        partition) $ctl "$2" path_a clear; $ctl "$2" path_b clear ;;
        *)         $ctl "$2" path_a clear ;;
    esac >/dev/null
}

trap 'reset_paths' EXIT
mkdir -p "$out"
count() { set -- $1; echo $#; }
total=$(( reps * $(count "$timeouts") * $(count "$transports") * $(count "$faults") * $(count "$targets") )) i=0
started=$(date +%s)

for rep in $(seq 1 "$reps"); do
for to in $timeouts; do
for tr in $transports; do
for fault in $faults; do
for target in $targets; do
    i=$((i + 1))
    dir="$out/${tr}_${to}_${fault}_${target}/rep$rep"
    [ -f "$dir/meta.json" ] && continue
    mkdir -p "$dir"

    lo=${to%-*} hi=${to#*-}
    mptcp=true; [ "$tr" = tcp ] && mptcp=false
    elapsed=$(( $(date +%s) - started ))
    echo "[$i/$total] $tr $to $fault $target rep$rep (elapsed ${elapsed}s)"

    MPTCP=$mptcp ELECT_MIN=${lo}ms ELECT_MAX=${hi}ms \
        docker compose up -d --force-recreate --no-build >/dev/null 2>&1
    run_start=$(now) run_start_mono=$(mono)
    sleep "$warmup"

    leader=$(current_leader)
    if [ -z "$leader" ]; then
        echo "  no leader after warm-up; skipping" >&2
        echo "no leader after warm-up" > "$dir/error"
        continue
    fi
    if [ "$target" = leader ]; then
        victim=$leader
    else
        victim=$(printf '%s\n' peer1 peer2 peer3 | grep -vx "$leader" | head -1)
    fi

    fault_start=$(now) fault_start_mono=$(mono)
    apply_fault "$fault" "$victim"
    sleep "$fault_len"
    fault_end=$(now) fault_end_mono=$(mono)
    clear_fault "$fault" "$victim"
    sleep "$recover"
    run_end=$(now) run_end_mono=$(mono)

    docker compose logs --no-log-prefix 2>/dev/null | grep '^{' | sort > "$dir/logs.jsonl"
    cat > "$dir/meta.json" <<EOF
{"transport":"$tr","mptcp":$mptcp,"timeout":"$to","elect_min_ms":$lo,"elect_max_ms":$hi,
 "fault":"$fault","target":"$target","victim":"$victim","leader_at_fault":"$leader","rep":$rep,
 "run_start":"$run_start","fault_start":"$fault_start","fault_end":"$fault_end","run_end":"$run_end",
 "run_start_mono":$run_start_mono,"fault_start_mono":$fault_start_mono,"fault_end_mono":$fault_end_mono,"run_end_mono":$run_end_mono,
 "warmup_s":$warmup,"snapshot_every":$SNAPSHOT_EVERY,"fault_s":$fault_len,"recover_s":$recover,"kernel":"$(uname -r)"}
EOF
    reset_paths
done; done; done; done; done
echo "done: $out ($(( $(date +%s) - started ))s)"
