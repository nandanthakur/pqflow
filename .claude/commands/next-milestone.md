---
description: Work on an open issue, from plan to a commit message
---
1. Read AGENTS.md. Take the issue I name, or the first open one in the order of issue 231, which is not on hold and has no open pull request. If there is none, say so and stop.
2. Read the issue and the code it names; both may have changed since it was filed. Give a short plan (the files to touch and the tests to add) and wait for my OK.
3. Implement it, add tests under `tests/`, and update the topic page in `docs/` if the CLI or config changed. How the code works goes in the module's `//!` comment.
4. Run `dev/run check`, `dev/run test` and the suites that AGENTS.md names for what you touched. Then run the sample project end to end: `dev/run exec sh -c 'cargo run -- gen-data && cargo run -- run'`.
5. For a milestone, add it to `docs/roadmap.md`. Suggest a commit message, and tick the boxes of the issue that are done once I agree.
