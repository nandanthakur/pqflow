#!/usr/bin/env bash
# Run the Google Cloud Storage integration tests (tests/it/gcs.rs) against
# fake-gcs-server on localhost:4443 (`dev/run gcs` starts it). Any variable
# already set wins over the local emulator defaults below.
set -euo pipefail

export GOOGLE_BASE_URL="${GOOGLE_BASE_URL:-http://localhost:4443}"
export GOOGLE_SKIP_SIGNATURE="${GOOGLE_SKIP_SIGNATURE:-true}"
# Writes (unlike reads) still ask for a token, and without credentials the client
# falls back to the GCE metadata server. A key with `disable_oauth` sends an empty
# token instead, which fake-gcs-server accepts.
emulator_key='{"private_key":"","private_key_id":"","client_email":"","disable_oauth":true}'
export GOOGLE_SERVICE_ACCOUNT_KEY="${GOOGLE_SERVICE_ACCOUNT_KEY:-$emulator_key}"
export PQFLOW_GCS_TEST_BUCKET="${PQFLOW_GCS_TEST_BUCKET:-pqflow-test}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
# Arguments replace this filter: `$0 gcs::<test>` runs one test.
[[ $# -gt 0 ]] || set -- gcs::
# FEATURES builds with those features, to share a build that has them.
cargo test --locked ${FEATURES:+--features "$FEATURES"} --test it -- --ignored "$@"
