#!/usr/bin/env bash
# The repo's checks. Exit 0 only when the branch is fit to review.
#
# The gate runs this script from the main checkout with the job's worktree as
# the working directory. Keep it fast, deterministic and non-interactive: no
# watch modes, no prompts, nothing that rewrites files.
#
# Docs-only changes skip the Rust build: DataFusion makes a cold build take
# minutes. Only the Stop hook sets FACTORY_CHANGED_PATHS; the gate always runs
# everything.
set -euo pipefail

# Non-login shells (the gate, the runner's LaunchAgent) may lack rustup's PATH.
[[ -d "$HOME/.cargo/bin" ]] && export PATH="$HOME/.cargo/bin:$PATH"

if [[ "${FACTORY_CHECKS_CONTEXT:-}" == "stop-hook" && -n "${FACTORY_CHANGED_PATHS:-}" ]]; then
  if ! grep -qvE '\.md$' <<<"$FACTORY_CHANGED_PATHS"; then
    echo "checks.sh: only Markdown changed, skipping cargo checks."
    exit 0
  fi
fi

cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
