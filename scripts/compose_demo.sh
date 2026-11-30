#!/bin/bash
# Against the compose.yaml stack: submits jobs through raed1, kills raed2
# while they run, starts it again, and waits until every job is final.
#
#   docker compose up --build -d && ./scripts/compose_demo.sh [JOBS]
#
# Prints the queue's job counts (raed_jobs from /metrics, which counts the
# whole shared queue) as it goes. Every job should end "done": raed2's jobs
# die with it and run again on raed1 or raed3 once its 5 s lease ends.
set -eu
cd "$(dirname "$0")/.."
JOBS=${1:-30}
TOKEN=${RAE_TOKEN:-demo}

counts() {
    curl -sf "http://127.0.0.1:$1/metrics" | grep '^raed_jobs{' | sed 's/raed_jobs{state="\(.*\)"} /\1=/' | tr '\n' ' '
}

for port in 7881 7882 7883; do
    tries=0
    until curl -sf -m 2 "http://127.0.0.1:$port/health" > /dev/null; do
        tries=$((tries + 1))
        [ "$tries" -gt 120 ] && { echo "no healthy raed on port $port after 60 s"; exit 1; }
        sleep 0.5
    done
done
echo "3 raeds healthy"

for i in $(seq "$JOBS"); do
    # Every fifth job is in group gpu (1 at a time across all three raeds).
    group=""
    [ $((i % 5)) -eq 0 ] && group=',"group":"gpu"'
    curl -sf -H "Authorization: Bearer $TOKEN" \
        --json "{\"name\":\"demo-$((i % 3))\",\"program\":\"sleep\",\"args\":[\"2\"]$group}" \
        http://127.0.0.1:7881/jobs > /dev/null
done
echo "submitted $JOBS jobs through raed1: $(counts 7881)"

sleep 3
docker compose kill raed2 > /dev/null 2>&1
echo "killed raed2:  $(counts 7881)"
sleep 2
docker compose start raed2 > /dev/null 2>&1
echo "started raed2: $(counts 7881)"

start=$(date +%s)
while true; do
    c=$(counts 7881)
    if ! echo "$c" | grep -qE '(queued|running)=[1-9]'; then break; fi
    if [ $(($(date +%s) - start)) -gt 180 ]; then echo "still not final after 180 s: $c"; exit 1; fi
    sleep 1
done
echo "all final:     $c"
echo "$c" | grep -qE '(failed|cancelled)=[1-9]' && { echo "some jobs did not end done"; exit 1; }
echo "ok: every job done"
