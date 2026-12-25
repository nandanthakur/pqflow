#!/usr/bin/env bash
# Print how long runs take (tests/it/benchmarks.rs), in a release build: about a minute once
# it is built. Compare two commits on the same machine, with nothing else running.
set -euo pipefail

cd "$(dirname "$0")/.."
[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"
cargo test --release --locked --test it -- --ignored --exact benchmarks::timings
