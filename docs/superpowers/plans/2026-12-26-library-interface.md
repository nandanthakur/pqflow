# Library Interface Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let another Rust program load and run a pqflow project, with results as values and progress as events, while only `main.rs` prints.

**Architecture:** Tasks 1 to 3 add the layer `events` and turn every print into an event, from the run loop down to the storage code. Task 4 makes the remaining commands return what they printed. Task 5 adds the layer `interface` with `Project`, moves `main.rs` onto it and decides the public names. Task 6 updates the documents. See the [design](../specs/2026-12-26-library-interface-design.md).

**Tech Stack:** Rust 2021, DataFusion 56, Clippy's `print_stdout`, `print_stderr` and `disallowed_methods`. No new dependency.

---

## Before you start

- Work on the branch `library-interface`, which starts from `main` at `b50d158`.
- **The code is in patches**, one per task, in [`2026-12-26-library-interface/`](2026-12-26-library-interface/). Every one was written and tried in a copy of the repository, in this order. A task describes its patch, so that you can review it; it doesn't repeat it.
- If `main` has moved and a patch doesn't apply, use `git apply --3way`, and solve what is left from the task's description.
- **Checks** in a task means all four, and each must pass:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo clippy --all-targets --locked --features postgres,cluster,google-sheets,substrait -- -D warnings
cargo test --locked
```

- Read Clippy's exit code, not only the last lines it prints.
- Tests that pass (unit, `tests/it`, `cached_rows`, documentation). 37 in `tests/it` are always ignored, because they need servers:

| After task | Unit | `it` | `cached_rows` | Doc |
|---|---|---|---|---|
| before | 94 | 930 | 1 | 0 |
| 1 | 94 | 930 | 1 | 0 |
| 2, 3 | 98 | 930 | 1 | 0 |
| 4 | 98 | 931 | 1 | 0 |
| 5, 6 | 98 | 940 | 1 | 1 |

- Keep the program from before the change, for Task 5:

```bash
cargo build --locked && cp target/debug/pqflow target/pqflow-before
```

## Files

| Task | New | Changed in `src/` |
|---|---|---|
| 1 | `events.rs`, `events/outcomes.rs`, `events/report.rs` (from `engine/`) | `engine/results`, `engine/runner/*`, `engine/watch`, `outputs/compact`, `lib` |
| 2 | `events/event.rs` | `events/*`, `engine/publish`, `engine/runner/*`, `engine/watch`, `lib`, `main` |
| 3 | | `storage/*`, `project/config`, `project/vars`, `outputs/*`, `engine/{compile,gen,load,runner,watch}`, `events/*`, `main` |
| 4 | `engine/test_run.rs` | `engine/{as_of,checks,compile,data_tests,metrics,query,unit_tests}`, `engine/runner/testing`, `project/config`, `project/config/{models,sources}`, `lib`, `main` |
| 5 | `interface.rs`, `interface/{options,project,report}.rs`, `clippy.toml`, `tests/it/library.rs` | `lib`, `main`, `engine/watch`, `project/vars` |
| 6 | `docs/library.md` | documents only |

---

### Task 1: A layer for results and their text

`ModelStats`, `ModelResult`, `TestResult` and `Compaction` are defined in the modules that print or store them. They move to a low layer, so that an event can carry them.

- `events/outcomes.rs` gets the data: `ModelStats` (from `report`), `ModelResult`, `ModelStatus`, `TestResult`, `TestStatus` (from `results`), `Compaction` (from `compact`).
- `events/report.rs` is `engine/report.rs`, moved. It keeps all text, and gets the line of a `Compaction`. Data and text are apart because an event needs the data and the text needs the event.
- `ModelStats::location` becomes a `String`. `Location` is in `storage`, which is above `events`.
- `tests/it/layers.rs` learns the layer.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-library-interface/1-outcomes.patch
```

- [ ] **Step 2: Run the checks.** Expected: the numbers of row 1.

- [ ] **Step 3: Commit**

```bash
git commit -m "refactor: put results and their text in a layer of their own"
```

---

### Task 2: A run reports events

- `events/event.rs` has `Event`, with a variant for each thing a run prints, and `Events`, where they are sent:

```rust
#[derive(Clone, Default)]
pub struct Events(Option<Arc<dyn Fn(Event) + Send + Sync>>);

impl Events {
    pub fn to(handler: impl Fn(Event) + Send + Sync + 'static) -> Self;
    pub(crate) fn send(&self, event: Event);
    pub(crate) fn warn(&self, text: impl Into<String>);
    pub(crate) fn attach(&self, ctx: &SessionContext);
    pub(crate) fn of(ctx: &SessionContext) -> Self;
}
```

- `events/report.rs` gets `Lines`, which turns an event into `Line::Out` or `Line::Err`. It remembers the longest model name of `RunStarted`, so `name_width` no longer goes through the run loop.
- `RunOptions` gets `events` and is no longer `Copy`; three tests clone it.
- `publish` returns its event. `Gate` counts with `TestCounts`, and the text of those counts moves to `events/report.rs`.
- `watch` and `watch_with` become one function that takes `&Events`.
- `main.rs` gets `printed()`, the handler that prints each event's line.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-library-interface/2-events.patch
```

- [ ] **Step 2: See that the run loop prints nothing.**

Run: `grep -rnE '\be?print(ln)?!' src/engine/runner src/engine/runner.rs src/engine/watch.rs src/engine/publish.rs`
Expected: no output.

- [ ] **Step 3: Run the checks.** Expected: the numbers of row 2.

- [ ] **Step 4: Commit**

```bash
git commit -m "refactor: report a run as events, which main prints"
```

---

### Task 3: The lower layers report events

- An `&Events` argument for what a command calls directly: `Config::load`, `load_project_with`, `vars::warn_unused`, `lock::acquire`, `compact`, `rollback`, and the object copies.
- `Events::of(ctx)` for what is deeper: `snapshot::replace`, `local_output::replace`, `StateFile`, `Location`'s copies. `compact`, `rollback` and the run attach the events to their session.
- `load_project(path)`, which tests use, drops warnings.
- `gen::generate` returns the files it wrote as `Vec<SampleFile>`.
- Most of the patch is tests: `Config::load`, `compact` and `rollback` get `&Events::default()`.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-library-interface/3-lower-layers.patch
```

- [ ] **Step 2: See that the lower layers print nothing.**

Run: `grep -rnE '\be?print(ln)?!' src/storage src/database src/project src/connectors src/outputs`
Expected: no output.

- [ ] **Step 3: Run the checks.** Expected: the numbers of row 3.

- [ ] **Step 4: Commit**

```bash
git commit -m "refactor: send warnings and progress of the lower layers as events"
```

---

### Task 4: Commands return what they printed

- `query`, `query_as_of` and `metrics::run` return a `DataFrame`, and `main.rs` prints it with `DataFrame::to_string`.
- `engine/test_run.rs` gets the sequence of `pqflow test` from `main.rs`. It adds each result to a list that the caller keeps, so results survive an error.
- `checks`, `data_tests` and `unit_tests` return a line per outcome instead of one text.
- `compile` takes the loaded project instead of loading it again.
- `Config` can be cloned. A cloned Google Sheets cache starts empty.
- New test: `freshness_is_printed_when_the_column_checks_cannot_run`. It fails before this task.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-library-interface/4-commands.patch
```

- [ ] **Step 2: See that only `main.rs` prints.**

Run: `grep -rnE '\be?print(ln)?!|\.show(_limit)?\(' src | grep -v '^src/main.rs'`
Expected: no output.

- [ ] **Step 3: Run the checks.** Expected: the numbers of row 4.

- [ ] **Step 4: Commit**

```bash
git commit -m "refactor: return the rows and test results that commands printed"
```

---

### Task 5: `Project`, and the public names

- `interface/` has `Project`, `Loader`, the options, the reports and `Failed`, as the [design](../specs/2026-12-26-library-interface-design.md#the-interface) lists them.
- `lib.rs` exports those, the small modules `event`, `catalog`, `inspect`, `compile`, `results` and `sample`, and the hidden `internals` with the old flat names. It denies printing.
- `clippy.toml` refuses `DataFrame::show` and `show_limit`.
- `main.rs` uses the public names alone. The warning about unused `--vars` moves from there into `Loader`.
- `tests/it/library.rs` has 8 tests on public names. `tests/it/layers.rs` learns the layer and gets one test, that `main.rs` doesn't use `internals`.

- [ ] **Step 1: Point the tests at `internals`.** This changes about 80 files and nothing but paths:

```bash
grep -rl 'pqflow::' tests | xargs perl -pi -e 's/(?<![\w])pqflow::/pqflow::internals::/g'
cargo fmt
```

- [ ] **Step 2: Apply the patch**

```bash
git apply docs/superpowers/plans/2026-12-26-library-interface/5-interface.patch
```

- [ ] **Step 3: Run the checks.** Expected: the numbers of row 5.

- [ ] **Step 4: See that Clippy refuses a print.** Add `pub fn printing() { println!("x"); }` at the end of `src/engine/gen.rs`.

Run: `cargo clippy --lib --locked`
Expected: ``error: use of `println!` ``. Remove the line again.

- [ ] **Step 5: Compare with the program from before.** Each program works on its own project, and both read the same data:

```bash
cargo build --locked
for p in pqflow-before debug/pqflow; do
  d=target/compare/$(basename "$p"); mkdir -p "$d"; cp -R models pqflow.toml "$d/"
  [ -d target/compare/data ] || target/pqflow-before -p target/compare gen-data > target/compare/gen.txt
  cp -Rp target/compare/data "$d/"
  for args in "run" "run" "run --test --full -j 1" "test" "compile" "dag" "catalog" "compact" "metric revenue --by country" "run --select nope" "inspect top_customers"; do
    echo "\$ $args"; bash -c "target/$p -p $d $args" 2>&1; echo "exit $?"
  done > "$d.txt"
done
diff target/compare/pqflow-before.txt target/compare/pqflow.txt
```

Expected: only times, run ids and the folder's name differ.

- [ ] **Step 6: Commit**

```bash
git add -A clippy.toml src tests
git commit -m "feat: add Project, the library interface"
```

---

### Task 6: Documents

- `docs/library.md` is new: adding the dependency, a run, errors, events, the other commands, and what to expect. `README.md` lists it.
- `CLAUDE.md` gets the two layers, the moved modules and the convention that only `main.rs` prints. M58 moves to `docs/roadmap.md`.
- `docs/development.md` says how a command reports, and what `internals` is for.
- The patches have done their work and go; they stay in the history of the branch.

- [ ] **Step 1: Apply the patch, and remove the patches**

```bash
git apply --index docs/superpowers/plans/2026-12-26-library-interface/6-docs.patch
git rm -rq docs/superpowers/plans/2026-12-26-library-interface
```

In this plan, change "in [`2026-12-26-library-interface/`](2026-12-26-library-interface/)" to "in `2026-12-26-library-interface/`, which the last task removed", because the link would lead nowhere.

- [ ] **Step 2: Check the links.**

Run: `scripts/docs-test.sh`
Expected: 2 tests pass.

- [ ] **Step 3: Run the checks.** Expected: the numbers of row 6.

- [ ] **Step 4: Commit**

```bash
git add docs/superpowers/plans/2026-12-26-library-interface.md
git commit -m "docs: describe the library interface"
```

---

## After the last task

- CI runs what this machine can't: the tests with servers, and the `duckdb` build. The patches changed names in those tests too, so open the pull request and wait for all of its checks before merging.
- Tick the steps of this plan.
