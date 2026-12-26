#!/usr/bin/env bash
# What the `dev` container does until it is stopped: pass on the ports of the servers in
# docker-compose.yml, so that a test finds each on `localhost` as it does outside Docker. A server
# may start later; its name is looked up for each connection.
set -euo pipefail

for forward in \
  9000:minio:9000 \
  4443:fake-gcs-server:4443 \
  10000:azurite:10000 \
  5433:postgres:5432 \
  3307:mysql:3306 \
  8124:clickhouse:8123 \
  1434:mssql:1433 \
  27018:mongodb:27017 \
  9043:cassandra:9042 \
  1522:oracle:1521; do
  # On both addresses of `localhost`.
  socat "TCP6-LISTEN:${forward%%:*},ipv6only=0,fork,reuseaddr" "TCP4:${forward#*:}" 2> /dev/null &
done

wait
