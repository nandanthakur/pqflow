---
description: Implement the next unchecked milestone from CLAUDE.md
---
1. Read CLAUDE.md and pick the first unchecked milestone in the Roadmap.
2. Give a short plan (the files to touch and the tests to add) and wait for my OK.
3. Implement it, add tests under `tests/`, and update README/CLAUDE.md if the CLI or config changed.
4. Run `cargo fmt && cargo clippy -- -D warnings && cargo test`, then run the pipeline end to end: `cargo run -- gen-data && cargo run -- run`.
5. Tick the milestone in CLAUDE.md and suggest a commit message.
