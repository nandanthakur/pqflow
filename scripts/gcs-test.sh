#!/usr/bin/env bash
# Run the Google Cloud Storage integration tests (tests/gcs.rs) against
# fake-gcs-server on localhost:4443 (`docker compose up -d`). Any variable
# already set wins over the local emulator defaults below.
set -euo pipefail

export GOOGLE_BASE_URL="${GOOGLE_BASE_URL:-http://localhost:4443}"
export GOOGLE_SKIP_SIGNATURE="${GOOGLE_SKIP_SIGNATURE:-true}"
export PQFLOW_GCS_TEST_BUCKET="${PQFLOW_GCS_TEST_BUCKET:-pqflow-test}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
cargo test --test gcs -- --ignored "$@"
