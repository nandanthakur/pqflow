---
description: Implement the next unchecked milestone from CLAUDE.md
---
1. Read CLAUDE.md and pick the first unchecked milestone in the Roadmap. If there is none, say so and stop.
2. Give a short plan (the files to touch and the tests to add) and wait for my OK.
3. Implement it, add tests under `tests/`, and update the topic page in `docs/` if the CLI or config changed. How the code works goes in the module's `//!` comment.
4. Run `cargo fmt && cargo clippy -- -D warnings && cargo test`, then run the pipeline end to end: `cargo run -- gen-data && cargo run -- run`.
5. Tick the milestone, move it from CLAUDE.md to `docs/roadmap.md`, and suggest a commit message.
