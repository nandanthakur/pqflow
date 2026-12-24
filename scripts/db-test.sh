#!/usr/bin/env bash
# Run the Postgres and MySQL source tests (tests/it/server_sources.rs) and the
# publishing tests (tests/it/publish.rs) against the servers from docker-compose.yml (`docker compose up -d --wait postgres mysql`).
# Any variable already set wins over the local defaults below; FEATURES replaces the Cargo features.
set -euo pipefail

export PQFLOW_POSTGRES_TEST_URL="${PQFLOW_POSTGRES_TEST_URL:-postgres://pqflow_reader:pq%2Fflow%40reader@localhost:5433/pqflow_test?sslmode=disable}"
export PQFLOW_POSTGRES_PUBLISH_URL="${PQFLOW_POSTGRES_PUBLISH_URL:-postgres://pqflow_writer:pq%2Fflow%40writer@localhost:5433/pqflow_test?sslmode=disable}"
# The server makes its own certificate: `preferred` encrypts without checking it.
export PQFLOW_MYSQL_TEST_URL="${PQFLOW_MYSQL_TEST_URL:-mysql://pqflow_reader:pq%2Fflow%40reader@127.0.0.1:3307/pqflow_test?sslmode=preferred}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
# Arguments replace this filter: `$0 server_sources::<test>` runs one test.
[[ $# -gt 0 ]] || set -- server_sources:: publish::
cargo test --features "${FEATURES:-postgres,mysql,sqlite}" --test it -- --include-ignored "$@"
