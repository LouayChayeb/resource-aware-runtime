#!/bin/bash
# The mixed workload of scripts/machine.sh run by GNU parallel instead of
# raed, on the same small machine (a cgroup: CPUS cores, MEM, no swap).
#
#   ./scripts/machine_parallel.sh JOBS_AT_ONCE [extra parallel options...]
#   ./scripts/machine_parallel.sh 8 --memfree 1300M
#   WORKLOAD=surprise ./scripts/machine_parallel.sh 8
#
# parallel gets --retries 3, the tries raed gives a job. Prints the same
# kind of lines as machine.sh, so machine_compare.sh-style runs line up.
set -eu
cd "$(dirname "$0")/.."
N=${1:-4}
shift || true
EXTRA="$*"
CPUS=${CPUS:-4}
MEM=${MEM:-3G}
command -v parallel > /dev/null || { echo "GNU parallel is not installed"; exit 1; }

cargo build --release -q --bin hog --example mixed_workload
DIR=$(mktemp -d)
trap 'rm -rf "$DIR"' EXIT
# The same jobs, in the same order (the address is not used with --print).
./target/release/examples/mixed_workload 127.0.0.1:1 1 ${WORKLOAD:-} --print > "$DIR/jobs.txt"

# The scope's cgroup is read from inside: the first command saves its path.
start=$(date +%s%N)
systemd-run --user --scope --quiet \
    -p MemoryMax="$MEM" -p MemorySwapMax=0 -p CPUQuota="$((CPUS * 100))%" -p OOMPolicy=continue \
    bash -c "
        cg=/sys/fs/cgroup\$(cut -d: -f3 /proc/self/cgroup)
        echo \$cg > '$DIR/cgroup'
        awk '/^usage_usec/ {print \$2}' \$cg/cpu.stat > '$DIR/cpu0'
        parallel -j $N --retries 3 $EXTRA --joblog '$DIR/joblog' < '$DIR/jobs.txt' > /dev/null 2>&1 || true
        awk '/^usage_usec/ {print \$2}' \$cg/cpu.stat > '$DIR/cpu1'
        cat \$cg/memory.peak > '$DIR/peak'
        awk '/^oom_kill / {print \$2}' \$cg/memory.events > '$DIR/ooms'
    "
end=$(date +%s%N)

jobs=$(wc -l < "$DIR/jobs.txt")
# joblog: one line per job (its last try); column 7 is the exit value,
# column 8 the signal.
failed=$(awk 'NR > 1 && ($7 != 0 || $8 != 0)' "$DIR/joblog" | wc -l)
wall_us=$(( (end - start) / 1000 ))
busy=$(( ($(cat "$DIR/cpu1") - $(cat "$DIR/cpu0")) * 100 / (wall_us * CPUS) ))
peak_mib=$(( $(cat "$DIR/peak") / 1048576 ))
ooms=$(cat "$DIR/ooms")
wall=$(awk "BEGIN {printf \"%.1f\", $wall_us / 1000000}")
echo "GNU parallel -j $N $EXTRA: $jobs jobs in ${wall} s: $((jobs - failed)) done, $failed failed"
echo "  CPU busy: ${busy}% of $CPUS cores; peak memory: ${peak_mib} MiB; OOM kills: ${ooms}"
echo "{\"tool\": \"parallel\", \"jobs_at_once\": $N, \"wall_s\": $wall, \"failed\": $failed, \"cpu_busy_pct\": $busy, \"peak_mib\": $peak_mib, \"oom_kills\": $ooms}"
