#!/usr/bin/env bash
# Run the Azure Blob Storage integration tests (tests/it/azure.rs) against
# Azurite on localhost:10000 (`dev/run azure` starts it). Any variable already
# set wins over the local emulator defaults below.
set -euo pipefail

export AZURE_STORAGE_USE_EMULATOR="${AZURE_STORAGE_USE_EMULATOR:-true}"
export AZURE_STORAGE_ACCOUNT_NAME="${AZURE_STORAGE_ACCOUNT_NAME:-devstoreaccount1}"
export PQFLOW_AZURE_TEST_CONTAINER="${PQFLOW_AZURE_TEST_CONTAINER:-pqflow-test}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
# Arguments replace this filter: `$0 azure::<test>` runs one test.
[[ $# -gt 0 ]] || set -- azure::
# FEATURES builds with those features, to share a build that has them.
cargo test --locked ${FEATURES:+--features "$FEATURES"} --test it -- --ignored "$@"
