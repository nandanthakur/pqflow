#!/usr/bin/env bash
# Run the ADBC tests through two drivers: DuckDB's own library, and the one of Apache Arrow for PostgreSQL.
# tests/it/adbc_sources.rs reads with both; tests/it/publish_adbc.rs and publish_databases.rs publish with the
# second, by its name `postgresql`. They need both and the server `postgres` of docker-compose.yml.
#
# `dev/run adbc` has all of it. Without it, install the drivers, for example with `dbc install duckdb` and
# `dbc install postgresql`. PQFLOW_ADBC_TEST_DUCKDB is the name of the first, and PQFLOW_ADBC_TEST_POSTGRES the
# path of the second one's library.
# FEATURES replaces the features of the build, to test one that has more. `duckdb` makes the files to read, and
# `postgres` looks at what was published.
set -euo pipefail

export PQFLOW_ADBC_TEST_DUCKDB="${PQFLOW_ADBC_TEST_DUCKDB:-duckdb}"
export PQFLOW_ADBC_TEST_POSTGRES="${PQFLOW_ADBC_TEST_POSTGRES:-/opt/adbc/libadbc_driver_postgresql.so}"
export PQFLOW_POSTGRES_TEST_URL="${PQFLOW_POSTGRES_TEST_URL:-postgres://pqflow_reader:pq%2Fflow%40reader@localhost:5433/pqflow_test?sslmode=disable}"
export PQFLOW_ADBC_PUBLISH_URL="${PQFLOW_ADBC_PUBLISH_URL:-postgres://pqflow_writer:pq%2Fflow%40writer@localhost:5433/pqflow_test?sslmode=disable}"

exec cargo test --locked --features "${FEATURES:-adbc,duckdb,postgres}" --test it -- --include-ignored \
  adbc_sources:: publish_adbc:: publish_databases::adbc::
