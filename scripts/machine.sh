#!/bin/bash
# Runs raed on a small "machine" and puts the mixed workload through it.
#
#   ./scripts/machine.sh [WORKERS] [extra raed flags...]
#   CPUS=4 MEM=3G ./scripts/machine.sh 8
#   WORKLOAD=surprise ./scripts/machine.sh 32 --aware   (memory hard to predict)
#
# The machine is a cgroup (systemd scope): CPUS cores of CPU time, MEM of
# RAM and no swap. raed and every job it starts live inside it, so an
# overloaded run gets jobs killed by the OOM killer inside the cgroup, not
# on the real machine. Afterwards it prints what the cgroup measured:
# CPU busy (share of CPUS x wall time), peak memory, OOM kills.
set -eu
cd "$(dirname "$0")/.."
WORKERS=${1:-4}
shift || true
CPUS=${CPUS:-4}
MEM=${MEM:-3G}
PORT=${PORT:-7990}
# What systemd does when the OOM killer kills a process in the cgroup.
# Its default, "stop", stops the whole unit: raed dies with the job.
# "continue" lets raed live, so the run can be measured to the end.
OOM_POLICY=${OOM_POLICY:-continue}

cargo build --release -q --bin raed --bin hog --example mixed_workload
DATA=$(mktemp -d)
trap 'rm -rf "$DATA"' EXIT

# systemd-run --scope runs raed itself in the new cgroup.
systemd-run --user --scope --quiet \
    -p MemoryMax="$MEM" -p MemorySwapMax=0 -p CPUQuota="$((CPUS * 100))%" -p OOMPolicy="$OOM_POLICY" \
    ./target/release/raed --listen "127.0.0.1:$PORT" --workers "$WORKERS" --data "$DATA" "$@" \
    > "$DATA/raed.log" 2>&1 &
RAED=$!
for _ in $(seq 50); do
    curl -s -o /dev/null "localhost:$PORT/health" && break
    sleep 0.1
done
CG=/sys/fs/cgroup$(cut -d: -f3 "/proc/$RAED/cgroup")
cpu_usec() { awk '/^usage_usec/ {print $2}' "$CG/cpu.stat"; }

cpu0=$(cpu_usec)
t0=$(date +%s%N)
if ! ./target/release/examples/mixed_workload "127.0.0.1:$PORT" 1 ${WORKLOAD:-}; then
    echo "the workload failed: raed $(kill -0 "$RAED" 2>/dev/null && echo "is still running" || echo "is gone")"
    tail -5 "$DATA/raed.log"
    ooms=$(cat "$CG/memory.events" 2>/dev/null | awk '/^oom_kill / {print $2}')
    echo "{\"workers\": $WORKERS, \"raed_died\": true, \"oom_kills\": \"${ooms:-cgroup gone}\"}"
    exit 0
fi
t1=$(date +%s%N)
cpu1=$(cpu_usec)

wall_us=$(( (t1 - t0) / 1000 ))
busy=$(( (cpu1 - cpu0) * 100 / (wall_us * CPUS) ))
peak_mib=$(( $(cat "$CG/memory.peak") / 1048576 ))
ooms=$(awk '/^oom_kill / {print $2}' "$CG/memory.events")
echo "machine: $CPUS cores, $MEM RAM, $WORKERS workers $* (OOM policy: $OOM_POLICY)"
echo "  CPU busy: ${busy}% of $CPUS cores over the run"
echo "  peak memory: ${peak_mib} MiB"
echo "  OOM kills: ${ooms}"
echo "{\"workers\": $WORKERS, \"cpu_busy_pct\": $busy, \"peak_mib\": $peak_mib, \"oom_kills\": $ooms}"

kill -INT "$RAED"
wait "$RAED" 2>/dev/null || true
