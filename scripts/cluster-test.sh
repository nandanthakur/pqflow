#!/usr/bin/env bash
# Run the Ballista tests (tests/it/cluster.rs) against an S3 server on
# localhost:9000 (`dev/run cluster` starts it). They start their own schedulers and
# workers from BALLISTA_SCHEDULER and BALLISTA_EXECUTOR, by default the ones
# installed by:
#   cargo install --locked ballista-scheduler@56.0.0 ballista-executor@56.0.0
# PQFLOW_WORKER_KEY / _SECRET give the workers a login of their own.
set -euo pipefail

export AWS_ENDPOINT="${AWS_ENDPOINT:-http://localhost:9000}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-minioadmin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_ALLOW_HTTP="${AWS_ALLOW_HTTP:-true}"
export AWS_CONDITIONAL_PUT="${AWS_CONDITIONAL_PUT:-etag}"
export PQFLOW_S3_TEST_BUCKET="${PQFLOW_S3_TEST_BUCKET:-pqflow-test}"
export PQFLOW_WORKER_KEY="${PQFLOW_WORKER_KEY:-$AWS_ACCESS_KEY_ID}"
export PQFLOW_WORKER_SECRET="${PQFLOW_WORKER_SECRET:-$AWS_SECRET_ACCESS_KEY}"

[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
BALLISTA_SCHEDULER="${BALLISTA_SCHEDULER:-$(command -v ballista-scheduler || true)}"
BALLISTA_EXECUTOR="${BALLISTA_EXECUTOR:-$(command -v ballista-executor || true)}"
if [[ -z "$BALLISTA_SCHEDULER" || -z "$BALLISTA_EXECUTOR" ]]; then
  echo "install ballista-scheduler and ballista-executor 56.0.0 first (see the top of $0)" >&2
  exit 1
fi
export BALLISTA_SCHEDULER BALLISTA_EXECUTOR

# Arguments replace this filter: `$0 cluster::<test>` runs one test. `1` and `2` are the two parts that CI runs on
# a machine each. What isn't in the second is in the first, so that none is left out.
early=cluster::a_worker_killed_early_never_leaves_a_wrong_output
case "${1:-}" in
  "") set -- cluster:: ;;
  1) set -- cluster:: --skip "$early" ;;
  2) set -- --exact "$early" ;;
esac
# One at a time: each test starts its own cluster. FEATURES replaces the features of the build.
cargo test --locked --features "${FEATURES:-cluster}" --test it -- --ignored --test-threads=1 "$@"
