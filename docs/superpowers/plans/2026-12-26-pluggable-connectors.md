# Pluggable Connectors Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let another Rust program add its own types of source and destination to a pqflow project, through the traits that pqflow's own databases, Google Sheets and Postgres publishing use.

**Architecture:** Task 1 gathers what a project is loaded from in one value, `Loading`. Tasks 2 and 3 add the traits in `project/connector.rs` and move the sources and then the destination onto them, with a registry, `Connectors`. Task 4 moves the layer `database` into `connectors`, now that the config no longer knows it. Task 5 makes the traits public, and task 6 documents them. See the [design](../specs/2026-12-26-pluggable-connectors-design.md).

**Tech Stack:** Rust 2021, DataFusion 56, `BoxFuture` of `futures` (already a dependency). No new dependency.

---

## Before you start

- Work on the branch `pluggable-connectors`, which starts from `library-interface` at `24b2902`. Its pull request must be merged before this one can be.
- **The code is in patches**, one per task, in [`2026-12-26-pluggable-connectors/`](2026-12-26-pluggable-connectors/). Every one was written and tried in a copy of the repository, in this order. A task describes its patch, so that you can review it; it doesn't repeat it.
- If the branch below has moved and a patch doesn't apply, use `git apply --3way`, and solve what is left from the task's description.
- **Checks** in a task means all four, and each must pass:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo clippy --all-targets --locked --features postgres,cluster,google-sheets,substrait -- -D warnings
cargo test --locked
```

- **Feature tests**, after tasks 2, 3 and 4, because the tests above leave out the code behind these features:

```bash
cargo test --locked --features postgres,cluster,google-sheets,substrait --test google_sheets --test it
```

- Read Clippy's exit code, not only the last lines it prints.
- Tests that pass in `cargo test --locked` (unit, `tests/it`, `cached_rows`, documentation). 37 in `tests/it` are always ignored, because they need servers:

| After task | Unit | `it` | `cached_rows` | Doc |
|---|---|---|---|---|
| before, 1 | 98 | 940 | 1 | 1 |
| 2, 3, 4 | 103 | 940 | 1 | 1 |
| 5, 6 | 103 | 948 | 1 | 2 |

- Keep the program from before the change, for Task 4:

```bash
cargo build --locked && cp target/debug/pqflow target/pqflow-before
```

## Files

| Task | New | Changed in `src/` |
|---|---|---|
| 1 | `util/connection_text.rs` | `engine/{load,watch}`, `interface/project`, `project/config`, `database/{connection,odbc}` |
| 2 | `project/connector.rs`, `project/connector/settings.rs`, `connectors/{built_in,database_source,google_sheet}.rs`; `google_sheet/api.rs` (from `google_sheets.rs`) | `connectors/sources`, `project/config`, `project/config/{expansion,publish,sources}`, `project/config/sources/parse`, `database`, `database/postgres`, `describe/catalog`, `engine/{cluster,load,publish,query,runner}`, `outputs/state`, `util/sql` |
| 3 | `connectors/postgres_destination.rs`; `postgres_destination/write.rs` (from `engine/publish/postgres.rs`) | `project/{connector,dag,settings}`, `project/config/{expansion,header,models,publish}`, `engine/{load,publish,runner}`, `describe/catalog`, `outputs/snapshot` |
| 4 | `connectors/database.rs` + `database/` (from `src/`) | paths only; `Cargo.toml`, `tests/it/layers.rs` |
| 5 | `tests/it/connectors.rs` | `lib`, `interface/project` |
| 6 | `docs/connectors.md` | documents only |

---

### Task 1: One value to load a project from

A path, `--vars` and `&Events` go through `load_project_with`, `watch` and `Loader` one by one, and the registry would be a fourth. They become one value first, in `engine/load.rs`:

```rust
#[derive(Clone)]
pub struct Loading {
    pub project: PathBuf,
    pub vars: Vec<String>,
    pub events: Events,
}

impl Loading {
    pub fn of(project: impl Into<PathBuf>) -> Self;
    pub fn with_vars<V: Into<String>>(self, vars: impl IntoIterator<Item = V>) -> Self;
    pub fn config(&self) -> Result<Config>;
    pub fn load(&self) -> Result<(Config, Dag)>;
}
```

- `load_project(path)`, which many tests use, stays and calls it. `load_project_with` goes.
- `watch(&Loading, jobs, test)` and `step_with(&Loading, before, jobs, test)` lose two arguments each. `Loader` wraps a `Loading`.
- `has_written_password` and what it needs move from `database/` to `util/connection_text.rs`. `project/config` uses it, and must not import `database` after task 2.
- The tests change in how they call these.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-pluggable-connectors/1-loading.patch
```

- [ ] **Step 2: Run the checks.** Expected: the numbers of row 1.

- [ ] **Step 3: Commit**

```bash
git commit -m "refactor: load a project from one value, Loading"
```

---

### Task 2: Sources open through a trait

The largest patch. Read `project/connector.rs` first, then `connectors/built_in.rs`.

- `project/connector.rs` has `SourceType`, `Source`, `Opening`, `Place` and `Connectors`; `connector/settings.rs` has `Settings`. The [design](../specs/2026-12-26-pluggable-connectors-design.md#the-traits) has their signatures.
- `config::Source` has two variants: `File(FileSource)` and `Connector(Connector { kind, source: Arc<dyn Source> })`.
- `Config.sources` is `#[serde(skip)]`. `Config::load_with` gets `&Connectors`, reads the rest of the file with `serde`, and then the sources. The error for a file without `[sources]` keeps its text.
- `config/expansion.rs` expands `${NAME}` in the keys that a type's `variables()` names, instead of in fixed ones.
- `connectors/database_source.rs` implements the traits for `DatabaseType` and `Database`, with the checks that were in `config/sources/parse.rs`. `connectors/google_sheet.rs` does it for sheets.
- `connectors/sources.rs` gets `table_of`: a source with `reads_on_open` is opened once for a config, and a failure is kept too. This replaces the cache of sheets. A cloned config starts without any, as before.
- `database/postgres.rs` gets `target()`, the text whose hash the run state keeps. **It must stay exactly what `Debug` gave**; `Target { host: "db", port: 5432, … }` is pinned by a test there.
- In the tests, `Config::load(path, events)` becomes `Loading::of(path).config()`. Two assertions about the inside of a database source become one about its `place()` and a unit test of its columns.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-pluggable-connectors/2-sources.patch
```

- [ ] **Step 2: See that the config doesn't know the databases.**

Run: `grep -rn 'crate::database' src/project`
Expected: only lines in `src/project/config/publish.rs`, which task 3 changes.

- [ ] **Step 3: Run the checks and the feature tests.** Expected: the numbers of row 2, and no failure with the features.

- [ ] **Step 4: Commit**

```bash
git commit -m "refactor: open sources through the Source trait"
```

---

### Task 3: Publishing goes through a trait

- `project/connector.rs` gets `DestinationType`, `Destination`, `Rows` and `Written`, and `Connectors` a second list.
- `ModelSettings.publish` keeps the table as written (`RawPublish`), because headers and `[models]` are merged before the type matters. `Dag::with_destinations` parses it into `Model.publish: Option<Publish { kind, destination }>`.
- `connectors/postgres_destination.rs` has the settings, the check for the feature `postgres`, and the target. The code that writes moves to `postgres_destination/write.rs`.
- `engine/publish.rs` keeps what is the same for every destination: when to publish, the saved hash, two models with one target, and a target that is also a source.
- `Model` is no longer `PartialEq`, and `ModelSettings` no longer `Eq`, because a destination can't be compared.
- The error texts of the design's [first two differences](../specs/2026-12-26-pluggable-connectors-design.md#what-a-user-sees) change here.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-pluggable-connectors/3-destinations.patch
```

- [ ] **Step 2: See that nothing below `connectors` or in `engine` uses a database.**

Run: `grep -rnE 'crate::database|postgres::' src/project src/engine src/describe src/outputs`
Expected: no output.

- [ ] **Step 3: Run the checks and the feature tests.** Expected: the numbers of row 3, and no failure with the features.

- [ ] **Step 4: Commit**

```bash
git commit -m "refactor: publish through the Destination trait"
```

---

### Task 4: The database types move into `connectors`

Only moves and paths: `src/database.rs` and `src/database/` go to `src/connectors/`, and `crate::database` becomes `crate::connectors::database`. `tests/it/layers.rs` loses the layer, and three comments in `Cargo.toml` name the new paths.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-pluggable-connectors/4-database.patch
```

- [ ] **Step 2: Run the checks and the feature tests.** Expected: the numbers of row 4, and no failure with the features.

- [ ] **Step 3: Compare with the program from before.** Each program works on its own project, both read the same data, and the last commands have a database and a sheet, which this build can't open:

```bash
cargo build --locked
c=target/compare-connectors; mkdir -p "$c"; cp -R models pqflow.toml "$c/"
target/pqflow-before -p "$c" gen-data > /dev/null
for p in pqflow-before debug/pqflow; do
  d=$c/$(basename "$p"); mkdir "$d"; cp -R models pqflow.toml "$d/"; cp -Rp "$c/data" "$d/"
  try() { for args in "$@"; do echo "\$ $args"; bash -c "target/$p -p $d $args" 2>&1; echo "exit $?"; done; }
  { try "run" "run" "run --test --full -j 1" "test" "compile" "dag" "catalog" "compact" "metric revenue --by country" "run --select nope"
    printf '\n[sources.shop]\ntype = "postgres"\nconnection = "postgres://u@h/db"\ntable = "t"\n' >> "$d/pqflow.toml"
    printf '\n[sources.pets]\ntype = "google_sheet"\nurl = "https://docs.google.com/spreadsheets/d/abc/edit"\n' >> "$d/pqflow.toml"
    printf 'SELECT * FROM shop' > "$d/models/a.sql"; printf 'SELECT * FROM pets' > "$d/models/b.sql"
    try "dag" "catalog" "run --select a" "run --select b"
  } > "$d.txt"
done
diff "$c/pqflow-before.txt" "$c/pqflow.txt"
```

Expected: only times, run ids and the folder's name differ, and `registering source 'pets':` is new in the errors about the sheet.

- [ ] **Step 4: Commit**

```bash
git commit -m "refactor: move the database types into connectors"
```

---

### Task 5: Types from other crates

- `lib.rs` gets `pub mod connector` with the traits, `BoxFuture`, `Opening`, `Place`, `Rows`, `Settings` and `Written`, and an example that is compiled as a test.
- `Loader` gets `source_type` and `destination_type`.
- `tests/it/connectors.rs` has 8 tests with a source `count` and a destination `shelf`, on public names alone.

- [ ] **Step 1: Apply the patch**

```bash
git apply --index docs/superpowers/plans/2026-12-26-pluggable-connectors/5-interface.patch
```

- [ ] **Step 2: Run the checks.** Expected: the numbers of row 5.

- [ ] **Step 3: See that the tests notice a source that is opened too often.** In `src/connectors/sources.rs`, change `if !source.reads_on_open() {` to `if true {`.

Run: `cargo test --locked --test it connectors::`
Expected: `the_catalog_shows_the_source_and_the_destination` fails and 7 pass. Change it back, and see with `git diff` that nothing is left.

- [ ] **Step 4: Commit**

```bash
git commit -m "feat: take source and destination types from other crates"
```

---

### Task 6: Documents

- `docs/connectors.md` is new: a source, a destination, settings and secrets, and what to expect. `README.md` and `docs/library.md` link to it.
- `CLAUDE.md` gets the new layout. M59 moves to `docs/roadmap.md`.
- The patches have done their work and go; they stay in the history of the branch.

- [ ] **Step 1: Apply the patch, and remove the patches**

```bash
git apply --index docs/superpowers/plans/2026-12-26-pluggable-connectors/6-docs.patch
git rm -rq docs/superpowers/plans/2026-12-26-pluggable-connectors
```

In this plan, change "in [`2026-12-26-pluggable-connectors/`](2026-12-26-pluggable-connectors/)" to "in `2026-12-26-pluggable-connectors/`, which the last task removed", because the link would lead nowhere.

- [ ] **Step 2: Check the links.**

Run: `scripts/docs-test.sh`
Expected: 2 tests pass.

- [ ] **Step 3: Run the checks.** Expected: the numbers of row 6.

- [ ] **Step 4: Commit**

```bash
git add docs/superpowers/plans/2026-12-26-pluggable-connectors.md
git commit -m "docs: describe connectors of your own"
```

---

## After the last task

- If the Postgres container of `docker-compose.yml` can run, `scripts/db-test.sh postgres` tests sources and publishing against a server. 37 tests pass.
- CI runs what this machine can't: the other servers, the storage emulators, a cluster, and the `duckdb`, `odbc` and `oracle` builds. Open the pull request and wait for all of its checks before merging.
- Tick the steps of this plan.
