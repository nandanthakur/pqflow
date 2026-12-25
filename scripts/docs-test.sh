#!/usr/bin/env bash
# Check the links between the documents (tests/it/doc_links.rs) in seconds: rustc builds that one
# file, without pqflow or DataFusion.
set -euo pipefail
cd "$(dirname "$0")/.."

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
CARGO_MANIFEST_DIR="$PWD" rustc --test --edition 2021 -o "$out/doc_links" tests/it/doc_links.rs
"$out/doc_links"
