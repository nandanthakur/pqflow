#!/usr/bin/env bash
# Check the links between the documents and the structure of the code in seconds: rustc builds these
# test files, which use the standard library alone, without pqflow or DataFusion. Then test the hook that
# keeps agents to dev/run.
set -euo pipefail
cd "$(dirname "$0")/.."

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
export CARGO_MANIFEST_DIR="$PWD"
for name in doc_links layers structure; do
  rustc --test --edition 2021 -o "$out/$name" "tests/it/$name.rs"
  "$out/$name"
done
python3 .claude/hooks/use-dev-run.py --test
