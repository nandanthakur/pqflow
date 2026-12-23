#!/usr/bin/env bash
# Run the S3 integration tests (tests/s3.rs) against MinIO on localhost:9000
# (`docker compose up -d`). Any AWS_* variable already set wins over the
# local MinIO defaults below.
set -euo pipefail

export AWS_ENDPOINT="${AWS_ENDPOINT:-http://localhost:9000}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-minioadmin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_ALLOW_HTTP="${AWS_ALLOW_HTTP:-true}"
# S3 only does conditional writes (overlap detection for the run state) when asked to.
export AWS_CONDITIONAL_PUT="${AWS_CONDITIONAL_PUT:-etag}"
export PQFLOW_S3_TEST_BUCKET="${PQFLOW_S3_TEST_BUCKET:-pqflow-test}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
cargo test --test s3 -- --ignored "$@"
