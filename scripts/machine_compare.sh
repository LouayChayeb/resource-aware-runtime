#!/bin/bash
# Runs scripts/machine.sh several times per setting, interleaved, and keeps
# each run's two JSON lines (workload, machine) in one line per run.
#
#   ./scripts/machine_compare.sh ROUNDS "4" "8" "12" "4 --some-flag"
set -eu
cd "$(dirname "$0")/.."
ROUNDS=$1
shift
for round in $(seq "$ROUNDS"); do
    for setting in "$@"; do
        # shellcheck disable=SC2086
        out=$(./scripts/machine.sh $setting 2>&1)
        work=$(echo "$out" | grep '^{"attempts"' | tail -1)
        machine=$(echo "$out" | grep '^{"workers"' | tail -1)
        echo "round $round | $setting | $work | $machine"
    done
done
