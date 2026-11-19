#!/bin/sh
# Starts or stops Prometheus (http://localhost:9090) and Grafana
# (http://localhost:3000, dashboard "Runtime") in Docker.
#
#   ./scripts/monitoring.sh up      start both
#   ./scripts/monitoring.sh down    stop and remove both
#
# Both use the host network, so they reach the runtime's metrics server at
# 127.0.0.1:9898 and are reachable from Windows at localhost.
set -eu
cd "$(dirname "$0")/.."
M="$PWD/monitoring"

PROMETHEUS_IMAGE=prom/prometheus:v3.1.0
GRAFANA_IMAGE=grafana/grafana:11.4.0

case "${1:-}" in
up)
    docker run -d --name rae-prometheus --network host \
        -v "$M/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
        "$PROMETHEUS_IMAGE" \
        --config.file=/etc/prometheus/prometheus.yml \
        --storage.tsdb.path=/prometheus \
        --web.listen-address=127.0.0.1:9090
    # Anonymous read-only access: the dashboard opens without logging in.
    docker run -d --name rae-grafana --network host \
        -e GF_SERVER_HTTP_ADDR=127.0.0.1 \
        -e GF_AUTH_ANONYMOUS_ENABLED=true \
        -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
        -e GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/grafana/dashboards/runtime.json \
        -v "$M/grafana/provisioning:/etc/grafana/provisioning:ro" \
        -v "$M/grafana/dashboards:/var/lib/grafana/dashboards:ro" \
        "$GRAFANA_IMAGE"
    echo "Prometheus: http://localhost:9090   Grafana: http://localhost:3000"
    ;;
down)
    docker rm -f rae-prometheus rae-grafana
    ;;
*)
    echo "usage: $0 up|down" >&2
    exit 1
    ;;
esac
