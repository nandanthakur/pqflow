#!/usr/bin/env bash
# Run the ODBC source tests (tests/it/odbc_sources.rs) through the SQLite driver. They need
# unixODBC, the driver and the sqlite3 command:
#
#   apt-get install unixodbc-dev libsqliteodbc sqlite3
#
# PQFLOW_ODBC_TEST_DRIVER is the driver's name in odbcinst.ini, or the path of its library.
# FEATURES replaces the features of the build, to test one that has more than `odbc`.
set -euo pipefail

export PQFLOW_ODBC_TEST_DRIVER="${PQFLOW_ODBC_TEST_DRIVER:-SQLite3}"

exec cargo test --locked --features "${FEATURES:-odbc}" --test it -- --include-ignored odbc_sources::
