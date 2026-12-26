#!/usr/bin/env bash
# Run this code on a project that the last release built (tests/it/upgrade.rs), which has to go on
# without rebuilding anything. It needs that project, at the path where the release ran it:
# `dev/run upgrade` starts `last-release` of dev/compose.yml for that. The test changes the project, so
# it runs once for each.
#
# PQFLOW_UPGRADE_PROJECT is the project's folder, and FEATURES replaces the features of the build. It
# also needs the sqlite3 command.
set -euo pipefail

export PQFLOW_UPGRADE_PROJECT="${PQFLOW_UPGRADE_PROJECT:-/upgrade/project}"

exec cargo test --locked --features "${FEATURES:-sqlite}" --test it -- --ignored upgrade::
