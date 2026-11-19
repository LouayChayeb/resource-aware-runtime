#!/bin/sh
# Starts or stops a local PostgreSQL server in Docker for the job history.
#
#   ./scripts/postgres.sh up      start it and wait until it accepts connections
#   ./scripts/postgres.sh psql    open a SQL prompt
#   ./scripts/postgres.sh down    stop and delete it (and its data)
#
# Local development only: it listens on 127.0.0.1:55432 (not reachable from
# other machines) and trusts every connection, so there is no password.
# Never use trust authentication on a server others can reach.
set -eu

NAME=rae-postgres
IMAGE=postgres:18.1

case "${1:-}" in
up)
    docker run -d --name "$NAME" \
        -p 127.0.0.1:55432:5432 \
        -e POSTGRES_HOST_AUTH_METHOD=trust \
        "$IMAGE" >/dev/null
    printf "waiting for PostgreSQL"
    for _ in $(seq 30); do
        if docker exec "$NAME" pg_isready -q -U postgres; then
            echo " ready: host=127.0.0.1 port=55432 user=postgres dbname=postgres"
            exit 0
        fi
        printf "."
        sleep 1
    done
    echo " not ready after 30 s" >&2
    exit 1
    ;;
psql)
    docker exec -it "$NAME" psql -U postgres
    ;;
down)
    docker rm -f "$NAME"
    ;;
*)
    echo "usage: $0 up|psql|down" >&2
    exit 1
    ;;
esac
