#!/usr/bin/env bash
# Run the tests that need a database server from docker-compose.yml: the sources
# (tests/it/server_sources.rs, mongodb_sources.rs, cassandra_sources.rs) and publishing (tests/it/publish.rs for postgres,
# tests/it/publish_databases.rs for the others but cassandra).
#
# `dev/run postgres` starts the server, runs `scripts/db-test.sh postgres` and removes the server.
#
# Without a server's name it tests all of them but Oracle, which needs its own client. After `--` come filters for `cargo test`:
# `scripts/db-test.sh mysql -- server_sources::a_wrong`.
# Any variable already set wins over the local defaults below. FEATURES replaces the features of
# the build, which are the servers' names, to test one that has more.
set -euo pipefail

export PQFLOW_POSTGRES_TEST_URL="${PQFLOW_POSTGRES_TEST_URL:-postgres://pqflow_reader:pq%2Fflow%40reader@localhost:5433/pqflow_test?sslmode=disable}"
export PQFLOW_POSTGRES_PUBLISH_URL="${PQFLOW_POSTGRES_PUBLISH_URL:-postgres://pqflow_writer:pq%2Fflow%40writer@localhost:5433/pqflow_test?sslmode=disable}"
# The server makes its own certificate: `preferred` encrypts without checking it.
export PQFLOW_MYSQL_TEST_URL="${PQFLOW_MYSQL_TEST_URL:-mysql://pqflow_reader:pq%2Fflow%40reader@127.0.0.1:3307/pqflow_test?sslmode=preferred}"
export PQFLOW_MYSQL_PUBLISH_URL="${PQFLOW_MYSQL_PUBLISH_URL:-mysql://pqflow_writer:pq%2Fflow%40writer@127.0.0.1:3307/bi?sslmode=preferred}"
export PQFLOW_CLICKHOUSE_TEST_URL="${PQFLOW_CLICKHOUSE_TEST_URL:-clickhouse://pqflow_reader:pq%2Fflow%40reader@localhost:8124/pqflow_test?sslmode=disable}"
export PQFLOW_CLICKHOUSE_PUBLISH_URL="${PQFLOW_CLICKHOUSE_PUBLISH_URL:-clickhouse://pqflow_writer:pq%2Fflow%40writer@localhost:8124/bi?sslmode=disable}"

# `require` encrypts without checking the certificate, which the server makes itself.
export PQFLOW_MSSQL_TEST_URL="${PQFLOW_MSSQL_TEST_URL:-mssql://pqflow_reader:pq%2Fflow%40reader1A@localhost:1434/pqflow_test?sslmode=require}"
# A database of its own, which the publishing tests create.
export PQFLOW_MSSQL_PUBLISH_URL="${PQFLOW_MSSQL_PUBLISH_URL:-mssql://pqflow_writer:pq%2Fflow%40writer1A@localhost:1434/pqflow_publish?sslmode=require}"
export PQFLOW_MSSQL_ADMIN_PASSWORD="${PQFLOW_MSSQL_ADMIN_PASSWORD:-pqFlow-admin-1}"

export PQFLOW_MONGODB_TEST_URL="${PQFLOW_MONGODB_TEST_URL:-mongodb://pqflow_reader:pq%2Fflow%40reader@localhost:27018/pqflow_test?tls=false}"
export PQFLOW_MONGODB_PUBLISH_URL="${PQFLOW_MONGODB_PUBLISH_URL:-mongodb://pqflow_writer:pq%2Fflow%40writer@localhost:27018/bi?tls=false}"

export PQFLOW_CASSANDRA_TEST_URL="${PQFLOW_CASSANDRA_TEST_URL:-cassandra://pqflow_reader:pq%2Fflow%40reader@localhost:9043/pqflow_test?sslmode=disable}"

# Needs Oracle Instant Client where the system looks for libraries, or in LD_LIBRARY_PATH.
export PQFLOW_ORACLE_TEST_URL="${PQFLOW_ORACLE_TEST_URL:-oracle://pqflow_reader:pq%2Fflow%40reader@localhost:1522/FREEPDB1?sslmode=disable}"
export PQFLOW_ORACLE_PUBLISH_URL="${PQFLOW_ORACLE_PUBLISH_URL:-oracle://pqflow_writer:pq%2Fflow%40writer@localhost:1522/FREEPDB1?sslmode=disable}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"

servers=()
while [[ $# -gt 0 && "$1" != "--" ]]; do
  servers+=("$1")
  shift
done
[[ $# -eq 0 ]] || shift
[[ ${#servers[@]} -gt 0 ]] || servers=(postgres mysql clickhouse mssql mongodb cassandra)
if [[ $# -eq 0 ]]; then
  set -- server_sources:: mongodb_sources:: cassandra_sources:: publish_databases::
  [[ " ${servers[*]} " != *" postgres "* ]] || set -- "$@" publish::
fi
features="${FEATURES:-$(IFS=,; echo "${servers[*]}")}"
# A server the build can't read has no tests in it, and that would look like a pass.
for server in "${servers[@]}"; do
  if [[ ",$features," != *",$server,"* ]]; then
    echo "FEATURES has no $server, so none of its tests would run" >&2
    exit 1
  fi
done
# A build can read more servers than those that run.
PQFLOW_TEST_SERVERS="$(IFS=,; echo "${servers[*]}")"
export PQFLOW_TEST_SERVERS
for server in postgres mysql clickhouse mssql mongodb cassandra oracle; do
  [[ " ${servers[*]} " == *" $server "* ]] || set -- "$@" --skip "$server"
done
# Those through a driver are scripts/adbc-test.sh's.
cargo test --locked --features "$features" --test it -- --include-ignored "$@" --skip adbc
