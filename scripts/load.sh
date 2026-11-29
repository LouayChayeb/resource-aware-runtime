#!/bin/bash
# Starts a fresh raed, puts examples/load.rs through it, and with PERF=1
# records a CPU profile of raed meanwhile and prints its hottest functions.
#
#   ./scripts/load.sh [sqlite|postgres] [CLIENTS] [JOBS_EACH] [delayed|run]
#   PERF=1 ./scripts/load.sh sqlite 8 250
set -eu
cd "$(dirname "$0")/.."
BACKEND=${1:-sqlite}
CLIENTS=${2:-8}
EACH=${3:-250}
MODE=${4:-delayed}
PORT=${PORT:-7991}
cargo build --release -q --bin raed --example load
DIR=$(mktemp -d)
trap 'rm -rf "$DIR"' EXIT

case "$BACKEND" in
sqlite) store=(--data "$DIR") ;;
postgres)
    # Fails if it is already running; that's fine.
    ./scripts/postgres.sh up > /dev/null 2>&1 || true
    store=(--postgres postgresql://postgres@127.0.0.1:55432/postgres --schema "load_$$")
    ;;
*) echo "backend: sqlite or postgres"; exit 2 ;;
esac
./target/release/raed --listen "127.0.0.1:$PORT" --workers 8 --max-queued 0 "${store[@]}" \
    > "$DIR/raed.log" 2>&1 &
RAED=$!
for _ in $(seq 50); do curl -s -o /dev/null "localhost:$PORT/health" && break; sleep 0.1; done

# perf from linux-tools by its full path: the `perf` wrapper refuses WSL's
# kernel, the tool itself works.
PERF_BIN=$(ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -1 || true)
if [ "${PERF:-0}" = 1 ] && [ -n "$PERF_BIN" ]; then
    "$PERF_BIN" record -F 1999 -g -p "$RAED" -o "$DIR/perf.data" > /dev/null 2>&1 &
    PERF_PID=$!
    sleep 0.3
fi

./target/release/examples/load "127.0.0.1:$PORT" "$CLIENTS" "$EACH" "$MODE"

if [ -n "${PERF_PID:-}" ]; then
    kill -INT "$PERF_PID"
    wait "$PERF_PID" 2>/dev/null || true
    echo "hottest functions in raed (share of CPU samples, self time):"
    "$PERF_BIN" report -i "$DIR/perf.data" --stdio --no-children --sort symbol 2>/dev/null \
        | grep -E '^ +[0-9]+\.[0-9]+%' | head -15
fi
kill -INT "$RAED"
wait "$RAED" 2>/dev/null || true
if [ "$BACKEND" = postgres ]; then ./scripts/postgres.sh down > /dev/null 2>&1; fi
