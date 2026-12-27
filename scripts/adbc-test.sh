#!/usr/bin/env bash
# Run the ADBC source tests (tests/it/adbc_sources.rs) through two drivers: DuckDB's own library, and the one
# of Apache Arrow for PostgreSQL. They need both and the server `postgres` of docker-compose.yml.
#
# `dev/run adbc` has all of it. Without it, install the drivers, for example with `dbc install duckdb` and
# `dbc install postgresql`. PQFLOW_ADBC_TEST_DUCKDB is the name of the first, and PQFLOW_ADBC_TEST_POSTGRES the
# path of the second one's library.
# FEATURES replaces the features of the build, to test one that has more. `duckdb` makes the files to read.
set -euo pipefail

export PQFLOW_ADBC_TEST_DUCKDB="${PQFLOW_ADBC_TEST_DUCKDB:-duckdb}"
export PQFLOW_ADBC_TEST_POSTGRES="${PQFLOW_ADBC_TEST_POSTGRES:-/opt/adbc/libadbc_driver_postgresql.so}"
export PQFLOW_POSTGRES_TEST_URL="${PQFLOW_POSTGRES_TEST_URL:-postgres://pqflow_reader:pq%2Fflow%40reader@localhost:5433/pqflow_test?sslmode=disable}"

exec cargo test --locked --features "${FEATURES:-adbc,duckdb}" --test it -- --include-ignored adbc_sources::
