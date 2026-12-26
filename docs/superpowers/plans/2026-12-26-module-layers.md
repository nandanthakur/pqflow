# Module Layers Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Put the 52 flat modules of `src/` into layers that import only downwards, without changing what pqflow does.

**Architecture:** Tasks 1 to 4 break the import loops in place, by moving a few items to the module they belong to. Task 5 moves the files into a folder per layer with a script and adds a test that enforces the rule. Task 6 updates the documents. See the [design](../specs/2026-12-26-module-layers-design.md).

**Tech Stack:** Rust 2021, DataFusion 56, Python 3 for the one-off move script.

---

## Before you start

- Work on the branch `module-layers`, which starts from `main`.
- "Move" means cut and paste, comments included, with no other edit. If a moved item needs a change, the step shows it.
- Line numbers shift as you go, so the steps name items, not lines.
- After each code step run `cargo fmt`; it sorts the imports.
- **Checks** in a task means all three, and each must pass:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

- Read Clippy's exit code, not only the last lines it prints. An import that a move leaves unused is an error.
- Before Task 1 `cargo test --locked` passes 94 unit tests, 926 in `tests/it` (37 ignored) and 1 in `cached_rows`. Those numbers stay the same until Task 5, which adds 4.

## Files

| Task | New | Changed |
|---|---|---|
| 1 | `src/executed_plans.rs`, `src/as_of.rs` | `parquet_write`, `row_cache`, `dag`, `outputs`, `output_write`, `local_output`, `snapshot`, `compact`, `runner/*`, `lib`, `main`, 2 test files |
| 2 | `src/column_types.rs` | `output_types`, `source_columns`, `write_checks`, `cluster/remote`, `lib` |
| 3 | `src/units.rs` | `dag`, `state`, `publish`, `report`, `sources`, `cluster`, `compact`, `inspect`, `test_select`, `runner/stages`, `lib` |
| 4 | `src/load.rs` | `query`, `compile`, `unit_tests`, `watch`, `lib` |
| 5 | `src/<layer>.rs` for 7 layers, `tests/it/layers.rs` | every file under `src/` but `database` (paths only), `tests/it/main.rs`, `tests/it/lock.rs` |
| 6 | | `CLAUDE.md`, `docs/development.md`, `docs/roadmap.md` |

---

### Task 1: Break the loop around `outputs`

**Files:**
- Create: `src/executed_plans.rs`, `src/as_of.rs`
- Modify: `src/parquet_write.rs`, `src/row_cache.rs`, `src/dag.rs`, `src/outputs.rs`, `src/output_write.rs`, `src/local_output.rs`, `src/snapshot.rs`, `src/compact.rs`, `src/runner/{merge,partitions,stages,write}.rs`, `src/lib.rs`, `src/main.rs`
- Test: `tests/it/snapshots.rs`, `tests/it/partition_types.rs` (paths only)

- [x] **Step 1: Move the executed plans.** Create `src/executed_plans.rs` with this header, then move `type Blocks`, `struct Plans` and `impl Plans` into it from `src/parquet_write.rs`:

```rust
//! The executed plans `--analyze` prints, collected while a model is written.

use datafusion::physical_plan::ExecutionPlan;
use std::sync::{Arc, Mutex};
```

In `src/parquet_write.rs` import `std::sync::Arc` alone, add `use crate::executed_plans::Plans;`, and shorten the first line of its comment to `//! Every Parquet write of a model's rows.`

In `src/row_cache.rs`, `src/compact.rs`, `src/output_write.rs` and `src/runner/{merge,partitions,stages,write}.rs`, import `Plans` from `crate::executed_plans` instead of `crate::parquet_write`. `one_writer`, `write_empty` and `write_staged` stay where they are. Add `mod executed_plans;` to `src/lib.rs`.

- [x] **Step 2: Make `sort_exprs` a method.** Delete `sort_exprs` from `src/parquet_write.rs`. In `src/dag.rs` add `use datafusion::logical_expr::SortExpr;` and, in `impl Model` before `resolve`:

```rust
    /// The `sort_by` keys as sort expressions: ASC puts NULLs last and DESC first,
    /// as `ORDER BY` does.
    pub(crate) fn sort_exprs(&self) -> Vec<SortExpr> {
        self.sort_by.iter().map(SortKey::sort_expr).collect()
    }
```

Change the two callers from `sort_exprs(model)` to `model.sort_exprs()`: `write_staged` in `src/parquet_write.rs` and `Output::register` in `src/outputs.rs`. Remove the `sort_exprs` import from `src/outputs.rs`.

- [x] **Step 3: Move `move_to_keep`.** Cut it from `src/snapshot.rs` and put it in `src/local_output.rs` before `discard`. `snapshot::local_path` is private, so the check is written out:

```rust
/// Move `from` to `to` in a snapshot, whose directory is made just before: one left empty
/// by a run that was killed would pass for a snapshot.
pub(crate) async fn move_to_keep(
    ctx: &SessionContext,
    from: &Location,
    to: &Location,
) -> Result<()> {
    if let Some(dir) = to
        .local_path()
        .with_context(|| format!("{to} is not a local path"))?
        .parent()
    {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    from.rename_to(ctx, to).await
}
```

Remove `use crate::snapshot::move_to_keep;` from `src/local_output.rs`. In `src/snapshot.rs` write `use crate::local_output::{self, move_to_keep};`.

- [x] **Step 4: Move reading a snapshot out of keeping one.** Create `src/as_of.rs` with this header, then move `context_as_of`, `context_as_of_for`, `register_stored` and `query_as_of` into it from `src/snapshot.rs`. In `query_as_of`, `crate::vars::plan_query` becomes `vars::plan_query`.

```rust
//! `pqflow query --as-of <run-id>`: reading every model as a run left it, from the
//! snapshots `snapshot` keeps.

use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::location::Location;
use crate::output_paths::{model_output, output_root};
use crate::output_types::register_output;
use crate::outputs::{register_view, Output};
use crate::query::tables_of_query;
use crate::snapshot::{check_name, entries, require_local, snapshot_dir};
use crate::sources::{self, output_context, reads_of};
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use std::collections::BTreeSet;
use std::path::Path;
```

In `src/snapshot.rs`:
- make `snapshot_dir`, `require_local` and `entries` `pub(crate)`;
- end the comment's sentence about `--as-of` with ``reads them (`as_of`).``;
- keep only these imports of the ones the moved functions shared:

```rust
use crate::output_paths::{output_root, staging_output};
use crate::outputs::swap_layout;
use datafusion::prelude::SessionContext;
```

and remove those of `output_types`, `query`, `sources` and `std::collections::BTreeSet`.

Add `pub mod as_of;` to `src/lib.rs`.

- [x] **Step 5: Follow the new path.** `src/main.rs`: import `as_of` from `pqflow` and call `as_of::query_as_of(...)`. `tests/it/snapshots.rs`: add `use pqflow::as_of;` and change its two `snapshot::context_as_of` to `as_of::context_as_of`. `tests/it/partition_types.rs`: add `as_of` to `use pqflow::{...}` and change its one call.

- [x] **Step 6: See that the loop is gone.**

Run: `grep -nE 'crate::(parquet_write|write_checks|partition_case)' src/outputs.rs; grep -n 'crate::parquet_write' src/row_cache.rs; grep -n 'crate::snapshot' src/local_output.rs; grep -nE 'crate::(query|sources)' src/snapshot.rs`
Expected: no output.

- [x] **Step 7: Run the checks, then commit.**

```bash
git add src tests && git commit -m "refactor: break the import loop around outputs"
```

---

### Task 2: Break the loop between `output_types` and `source_columns`

**Files:**
- Create: `src/column_types.rs`
- Modify: `src/output_types.rs`, `src/source_columns.rs`, `src/write_checks.rs`, `src/cluster/remote.rs`, `src/lib.rs`

- [x] **Step 1: Move the type functions.** Create `src/column_types.rs` with this header, then move `comparable`, `portable_type` and `map_leaves` into it from `src/output_types.rs`:

```rust
//! Column types as pqflow compares them and as it writes them.

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use std::sync::Arc;
```

Add `mod column_types;` to `src/lib.rs`.

- [x] **Step 2: Fix the imports.** In `src/output_types.rs` add `use crate::column_types::{comparable, portable_type};`, import only `DataType, Field, Schema` from `datafusion::arrow::datatypes` and remove `use std::sync::Arc;`. Import from `crate::column_types` instead of `crate::output_types`:
  - `src/source_columns.rs`: `comparable`
  - `src/write_checks.rs`: `comparable`, `portable_type`
  - `src/cluster/remote.rs`: `portable_type`

- [x] **Step 3: See that the loop is gone.**

Run: `grep -n 'crate::output_types' src/source_columns.rs`
Expected: no output.

- [x] **Step 4: Run the checks, and Clippy with the feature that gates `remote.rs`:**

Run: `cargo clippy --all-targets --locked --features cluster -- -D warnings`
Expected: no warnings.

- [x] **Step 5: Commit.**

```bash
git add src && git commit -m "refactor: give column types a module of their own"
```

---

### Task 3: Move items below the code that needs them

**Files:**
- Create: `src/units.rs`
- Modify: `src/dag.rs`, `src/state.rs`, `src/publish.rs`, `src/report.rs`, `src/sources.rs`, `src/cluster.rs`, `src/cluster/remote.rs`, `src/compact.rs`, `src/inspect.rs`, `src/inspect/suggest.rs`, `src/test_select.rs`, `src/runner/stages.rs`, `src/lib.rs`

- [x] **Step 1: Move `Reads` and `reads`** from `src/state.rs` to `src/dag.rs`, before `models_read`. Import `reads` from `crate::dag` in `src/sources.rs`, `src/cluster.rs`, `src/cluster/remote.rs`, `src/test_select.rs` and `src/runner/stages.rs`, whose three `state::reads(` become `reads(`. In `src/state.rs`:

```rust
use crate::dag::{reads, Dag, Model, Reads};
use std::collections::BTreeMap;
```

and add `use std::collections::BTreeSet;` to its `mod tests`, which still uses it.

- [x] **Step 2: Move `struct Published`** with its derives and comments from `src/publish.rs` to `src/state.rs`, before `pub struct State`. Remove `use crate::publish::Published;` from `src/state.rs`. In `src/publish.rs` add `use crate::state::Published;` and remove `use serde::{Deserialize, Serialize};`. Don't rename the struct or its fields: they are the format of the state file.

- [x] **Step 3: Move the formatting functions.** Create `src/units.rs` with this header, then move `thousands`, `human_bytes` and `duration` into it from `src/report.rs`:

```rust
//! Counts, sizes and times as pqflow prints them.

use std::time::Duration;
```

`tests/it/observability.rs` reads them from `report`, so `src/report.rs` keeps the names: `pub use crate::units::{duration, human_bytes, thousands};`. In `src/compact.rs`, `src/publish.rs`, `src/cluster.rs`, `src/inspect.rs` and `src/inspect/suggest.rs` import them from `crate::units`. Add `mod units;` to `src/lib.rs`.

- [x] **Step 4: See that the imports are gone.**

Run: `grep -n 'crate::state' src/sources.rs; grep -n 'crate::publish' src/state.rs; grep -n 'crate::report' src/compact.rs`
Expected: no output.

- [x] **Step 5: Run the checks, and Clippy for the gated code:**

Run: `cargo clippy --all-targets --locked --features postgres,cluster -- -D warnings`
Expected: no warnings. The tests that pin the fingerprints (`state::tests`) must pass unedited.

- [x] **Step 6: Commit.**

```bash
git add src && git commit -m "refactor: move shared items below the modules that use them"
```

---

### Task 4: Break the loop through `load_project`

`compile` loads the project, loading validates the unit tests, and `unit_tests` plans models with `compile`.

**Files:**
- Create: `src/load.rs`
- Modify: `src/query.rs`, `src/compile.rs`, `src/unit_tests.rs`, `src/watch.rs`, `src/lib.rs`

- [x] **Step 1: Move `plan`** from `src/compile.rs` to `src/query.rs`, after `explain_model`, and rename it to say what it does. Its body and comment stay:

```rust
pub(crate) async fn plan_as_view(ctx: &SessionContext, model: &Model) -> Result<String> {
```

In `src/unit_tests.rs` replace `use crate::compile;` with `use crate::query::plan_as_view;` and call `plan_as_view(&ctx, model)`. In `src/compile.rs` do the same, and name `plan_as_view` in the comment in `write_substrait`. Only that function uses `Context` now, so the imports there are:

```rust
use crate::load::load_project_with;
use crate::output_paths::output_root;
use crate::query::plan_as_view;
use crate::sources::{self, output_context, reads_of};
#[cfg(feature = "substrait")]
use anyhow::Context;
use anyhow::{bail, Result};
```

- [x] **Step 2: Move `load_project` and `load_project_with`** from `src/lib.rs` to a new `src/load.rs`:

```rust
//! Loading a project: its config, the DAG with its settings, and every check that
//! needs no data.

use crate::checks;
use crate::cluster;
use crate::config::Config;
use crate::dag::Dag;
use crate::metrics;
use crate::publish;
use crate::settings;
use crate::unit_tests;
use crate::vars;
use anyhow::Result;
use std::path::Path;

/// Load pqflow.toml and build the model DAG with its settings applied.
pub fn load_project(project: &Path) -> Result<(Config, Dag)> {
    load_project_with(project, &[])
}

/// `load_project` with `--vars key=value` arguments on top of the `[vars]` defaults.
pub fn load_project_with(project: &Path, cli_vars: &[String]) -> Result<(Config, Dag)> {
    let mut cfg = Config::load(project)?;
    cfg.resolved_vars = vars::resolve(&vars::from_config(&cfg.vars)?, cli_vars)?;
    let defaults = settings::ParquetWrite::of_config(&cfg)?;
    let dag = Dag::load(project, &cfg.source_names())?
        .with_settings(&cfg.models.settings)?
        .with_parquet_defaults(&defaults)
        .with_vars(&cfg.resolved_vars);
    metrics::validate(&cfg, &dag)?;
    unit_tests::validate(&cfg, &dag)?;
    publish::validate(&cfg, &dag)?;
    cluster::validate(&cfg, &dag)?;
    checks::validate(&cfg, &dag)?;
    Ok((cfg, dag))
}
```

In `src/lib.rs` add `mod load;`, remove the imports of `anyhow` and `Path`, and end the file with `pub use load::{load_project, load_project_with};`. In `src/watch.rs` import `crate::load::load_project_with` and call it without `crate::`.

- [x] **Step 3: Run the checks, and Clippy for the gated code:**

Run: `cargo clippy --all-targets --locked --features substrait -- -D warnings` (needs `protoc`)
Expected: no warnings.

- [x] **Step 4: Commit.**

```bash
git add src && git commit -m "refactor: load a project from a module, not the crate root"
```

---

### Task 5: Move the modules into layers

**Files:**
- Create: `tests/it/layers.rs`, `src/{util,storage,project,connectors,outputs,engine,describe}.rs`
- Move: every module but `database` into `src/<layer>/`; `src/outputs.rs` becomes `src/outputs/output.rs`
- Modify: `src/lib.rs`, `tests/it/main.rs`, `tests/it/lock.rs`

- [x] **Step 1: Write the test.** Create `tests/it/layers.rs` and add `mod layers;` after `mod large_copies;` in `tests/it/main.rs`:

```rust
//! The layers of `src/`: a module imports only its own layer and those below it, and the
//! modules of a layer don't import each other in a loop.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Lowest first. `src/lib.rs` and `src/main.rs` are above them all.
const LAYERS: [&str; 8] = [
    "util",
    "storage",
    "database",
    "project",
    "connectors",
    "outputs",
    "engine",
    "describe",
];

/// Every Rust file of `src/` but the two roots, as the path of its module (`["outputs",
/// "state"]`) and its text.
fn modules() -> Vec<(Vec<String>, String)> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut todo = vec![src.clone()];
    let mut modules = Vec::new();
    while let Some(path) = todo.pop() {
        if path.is_dir() {
            let entries = std::fs::read_dir(&path).unwrap();
            todo.extend(entries.map(|e| e.unwrap().path()));
            continue;
        }
        let module: PathBuf = path.strip_prefix(&src).unwrap().with_extension("");
        let module: Vec<String> = module
            .iter()
            .map(|part| part.to_str().unwrap().to_string())
            .collect();
        let is_root = module == ["lib"] || module == ["main"];
        if !is_root && path.extension().is_some_and(|e| e == "rs") {
            modules.push((module, std::fs::read_to_string(&path).unwrap()));
        }
    }
    modules.sort();
    modules
}

/// The paths after `crate::` in `text`, outside comments, as their first two names.
fn crate_paths(text: &str) -> BTreeSet<(String, String)> {
    let name = |text: &str| -> String {
        let end = |c: char| !c.is_alphanumeric() && c != '_';
        text.split(end).next().unwrap_or("").to_string()
    };
    text.lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(|line| line.split("crate::").skip(1))
        .map(|path| {
            let first = name(path);
            let second = path[first.len()..].strip_prefix("::").map(name);
            (first, second.unwrap_or_default())
        })
        .collect()
}

/// What is wrong with the imports of `module`, a file of the layer `module[0]`.
fn upward_imports(module: &[String], text: &str) -> Vec<String> {
    let rank = |layer: &str| LAYERS.iter().position(|l| *l == layer);
    let file = format!("src/{}.rs", module.join("/"));
    let Some(own) = rank(&module[0]) else {
        return vec![format!("{file} is in no layer")];
    };
    crate_paths(text)
        .into_iter()
        .filter_map(|(first, _)| match rank(&first) {
            Some(layer) if layer <= own => None,
            Some(_) => Some(format!(
                "{file} is in `{}` and imports `{first}`, a higher layer",
                module[0]
            )),
            None => Some(format!(
                "{file} imports `crate::{first}`; start the path with a layer, one per `use`"
            )),
        })
        .collect()
}

/// The modules that import each other in a loop, given what each one imports.
fn in_a_loop(imports: &BTreeMap<String, BTreeSet<String>>) -> Vec<String> {
    let reaches_itself = |start: &String| {
        let mut seen = BTreeSet::new();
        let mut todo: Vec<&String> = imports[start].iter().collect();
        while let Some(next) = todo.pop() {
            if seen.insert(next) {
                todo.extend(imports.get(next).into_iter().flatten());
            }
        }
        seen.contains(start)
    };
    let looped = imports.keys().filter(|m| reaches_itself(m));
    looped.cloned().collect()
}

#[test]
fn every_import_goes_down() {
    let modules = modules();
    assert!(modules.len() > 50, "{}", modules.len());
    let wrong: Vec<String> = modules
        .iter()
        .flat_map(|(module, text)| upward_imports(module, text))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn no_modules_import_each_other_in_a_loop() {
    let mut imports: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // A submodule counts as the module of the layer that it is in.
    for (module, text) in modules().iter().filter(|(module, _)| module.len() > 1) {
        let own = module[..2].join("::");
        let paths = crate_paths(text).into_iter();
        let others = paths
            .map(|(a, b)| format!("{a}::{b}"))
            .filter(|m| *m != own);
        imports.entry(own.clone()).or_default().extend(others);
    }
    let looped = in_a_loop(&imports);
    assert!(looped.is_empty(), "{}", looped.join("\n"));
}

#[test]
fn an_import_from_a_higher_layer_is_reported() {
    let module = ["outputs".to_string(), "state".to_string()];
    let text = "use crate::project::dag;\n// crate::engine::runner\nuse crate::outputs::output;\n";
    assert!(upward_imports(&module, text).is_empty());
    let wrong = upward_imports(&module, "    crate::engine::runner::run();\n");
    assert_eq!(wrong.len(), 1, "{wrong:?}");
    assert!(wrong[0].contains("src/outputs/state.rs"), "{}", wrong[0]);
    // The names `lib.rs` exports would hide the layer.
    for text in ["use crate::runner;", "use crate::{project, engine};"] {
        assert_eq!(upward_imports(&module, text).len(), 1, "{text}");
    }
    assert_eq!(upward_imports(&["helpers".to_string()], "").len(), 1);
}

#[test]
fn a_loop_is_reported() {
    let imports = |pairs: &[(&str, &str)]| {
        let one = |(a, b): &(&str, &str)| (a.to_string(), BTreeSet::from([b.to_string()]));
        pairs.iter().map(one).collect::<BTreeMap<_, _>>()
    };
    assert!(in_a_loop(&imports(&[("a", "b"), ("b", "c")])).is_empty());
    let looped = in_a_loop(&imports(&[("a", "b"), ("b", "c"), ("c", "b")]));
    assert_eq!(looped, ["b", "c"]);
}
```

- [x] **Step 2: See it fail.** It needs only the standard library, so it runs in seconds without DataFusion:

```bash
mkdir -p target/layers && CARGO_MANIFEST_DIR="$PWD" rustc --test --edition 2021 -o target/layers/test tests/it/layers.rs && target/layers/test
```

Expected: `every_import_goes_down` fails with lines such as `src/watch.rs is in no layer`. The two `..._is_reported` tests pass.

- [x] **Step 3: One `use` per path.** The script rewrites `crate::<module>`, so the one brace import of modules goes first. In `src/location.rs` replace `use crate::{object_copy, web};` with:

```rust
use crate::object_copy;
use crate::web;
```

Run: `grep -rn 'crate::{' src`
Expected: no output.

- [x] **Step 4: Move the files.** Save this outside the repository as `move.py`, and run `python3 <path>/move.py` once from the repository's root, with a clean `src/`. It is not committed.

```python
"""Move the modules of src/ into their layers and rewrite the paths to them."""
import pathlib
import re
import subprocess

LAYERS = {
    "util": "column_types expand files sql units",
    "storage": "azure_copy location lock object_copy parquet_footer web",
    "project": "config dag output_paths session settings vars",
    "connectors": "arrow_source excel google_sheets sheet_source source_columns sources",
    "outputs": "compact executed_plans local_output output_types output_write outputs "
    "parquet_write partition_case partition_types remote_output row_cache snapshot state "
    "write_checks",
    "engine": "as_of checks cluster compile data_tests gen load metrics publish query report "
    "results runner test_select unit_tests watch",
    "describe": "catalog inspect lineage",
}
# `outputs::outputs` would be a module inside one of the same name.
RENAMED = {"outputs": "output"}

src = pathlib.Path("src")
lib = (src / "lib.rs").read_text()
place = {}
for layer, names in LAYERS.items():
    (src / layer).mkdir()
    for name in names.split():
        new = RENAMED.get(name, name)
        place[name] = f"{layer}::{new}"
        subprocess.run(["git", "mv", f"src/{name}.rs", f"src/{layer}/{new}.rs"], check=True)
        # Git doesn't track an empty folder that an earlier change left behind.
        if name not in LAYERS and any((src / name).rglob("*.rs")):
            subprocess.run(["git", "mv", f"src/{name}", f"src/{layer}/{new}"], check=True)

path = re.compile(r"\bcrate::(\w+)")
for file in src.rglob("*.rs"):
    text = file.read_text()
    file.write_text(path.sub(lambda m: "crate::" + place.get(m[1], m[1]), text))

for layer, names in LAYERS.items():
    lines = []
    for name in sorted(RENAMED.get(n, n) for n in names.split()):
        old = next((k for k, v in RENAMED.items() if v == name), name)
        if name == "google_sheets":
            lines.append('#[cfg(feature = "google-sheets")]')
        seen = "pub" if f"pub mod {old};" in lib else "pub(crate)"
        lines.append(f"{seen} mod {name};")
    (src / f"{layer}.rs").write_text("\n".join(lines) + "\n")
```

- [x] **Step 5: Say what each layer is.** The script wrote the `mod` lines of each `src/<layer>.rs`. Put this above them, with an empty line between:

`src/util.rs`:

```rust
//! Helpers that know nothing of pqflow's config, models or files: SQL text, column types,
//! numbers as they are printed. The lowest layer (see `tests/it/layers.rs`).
```

`src/storage.rs`:

```rust
//! Paths and what is at them, on a local disk or in remote storage. Nothing here knows what
//! a model is.
```

`src/project.rs`:

```rust
//! What a project says: its config, its models and their settings, where its outputs go and
//! the sessions its limits ask for. Nothing here opens a source or an output.
```

`src/connectors.rs`:

```rust
//! Opening the sources of a project as tables. The database types are in `database`, below
//! `project`, because the config is checked against their list.
```

`src/outputs.rs`:

```rust
//! The Parquet outputs: writing, replacing, reading and compacting them, their snapshots and
//! the run state that says what they hold.
```

`src/engine.rs`:

```rust
//! What the commands do with a project: run its models, test, query, compile and publish them.
```

`src/describe.rs`:

```rust
//! Describing a project and its outputs without changing them.
```

- [x] **Step 6: Replace `src/lib.rs`:**

```rust
//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.
//!
//! The code is in layers, and each imports only itself and those above it in this list
//! (`tests/it/layers.rs` checks it). Code in `src/` names a module by its layer; the names
//! below are for the command line in `main.rs` and for `tests/`.

mod util;

mod storage;

pub mod database;

mod project;

mod connectors;

mod outputs;

mod engine;

mod describe;

#[cfg(feature = "google-sheets")]
pub use connectors::google_sheets;
pub use connectors::sheet_source;
pub use describe::{catalog, inspect, lineage};
pub use engine::load::{load_project, load_project_with};
pub use engine::{
    as_of, checks, cluster, compile, data_tests, gen, metrics, publish, query, report, results,
    runner, test_select, unit_tests, watch,
};
pub use outputs::{compact, remote_output, snapshot, state};
pub use project::{config, dag, settings, vars};
pub use storage::{location, lock, web};
pub use util::expand;
```

- [x] **Step 7: Fix the one path in a comment.** In `tests/it/lock.rs`, `src/lock.rs` becomes `src/storage/lock.rs`. Then run `cargo fmt`.

- [x] **Step 8: See the test pass.** Run the command of Step 2 again.
Expected: `4 passed; 0 failed`.

- [x] **Step 9: Check that Git sees moves.**

Run: `git add -A src tests && git diff --cached -M --summary | grep -c rename`
Expected: 76.

- [x] **Step 10: Run the checks, and Clippy for all the gated code in files that moved:**

Run: `cargo clippy --all-targets --locked --features postgres,cluster,google-sheets,substrait -- -D warnings`
Expected: no warnings; `cargo test --locked` passes 94, 930 and 1.

- [x] **Step 11: Commit** the moves alone, so that `git log --follow` works for every file.

```bash
git commit -m "refactor: put the modules in layers and check their imports"
```

---

### Task 6: Update the documents

**Files:**
- Modify: `CLAUDE.md`, `docs/development.md`, `docs/roadmap.md`

`tests/it/docs.rs` reads the `models/<name>.sql` line of `CLAUDE.md`: leave that line as it is.

- [x] **Step 1: Say what pqflow is now.** In `CLAUDE.md` replace "It is a learning and portfolio project. Keep it small, readable and fast to build." with:

```markdown
It is becoming a product that other projects run and build on. Keep it readable and fast to build,
and keep its behaviour stable: the command line, `pqflow.toml`, the output files and the state file.
```

- [x] **Step 2: Replace the layout.** In `CLAUDE.md` replace everything from `Command line and project (`src/`):` up to `Outside `src/`:` with:

```markdown
`src/` is in layers, listed here from the lowest. A module imports its own layer and earlier ones,
never a later one, and the modules of a layer don't import each other in a loop;
`tests/it/layers.rs` checks both. In `src/` write the layer in the path (`crate::storage::location`): the short names in `lib.rs`
are for `main.rs` and `tests/`.

`util/` — knows nothing of configs, models or files:
- `sql.rs` — quoting and placeholders; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared and as written; `units.rs` — counts, sizes and times as printed; `files.rs` — times and sizes of local files, and the `.sql` files of a folder

`storage/` — paths and what is at them:
- `location.rs` — local and remote paths; `web.rs` (`https://`); `lock.rs` — one writer per local `output_dir`; `parquet_footer.rs` — reading a footer
- `object_copy.rs` — copying an object, in parts when S3 finds it too large; `azure_copy.rs` — waiting for a copy that Azure finishes later

`database/` — what a database type is and the list of them, below `project` because the config is checked against it:
- one file per type (`postgres`, `mysql`, `sqlite`, `duckdb`, `clickhouse`, `mssql`, `oracle`, `flight_sql`, `odbc`, `mongodb`, `cassandra`, a feature each), `scan` (what DataFusion sees and which filters are pushed down), `join_keys` (sends the keys of a join to Postgres and MySQL), `table` (the SELECT, filters and casts of those pqflow writes a SELECT for), `server` (what those that take SQL share), `connection` (the URLs)

`project/` — what a project says:
- `config.rs` + `config/` — `pqflow.toml`, one module per table: `sources` (`sources/parse`), `models` (the one list of model settings), `header` (`-- pqflow:` lines), `tests`, `cluster`, `publish`, `vars`, `values`, `expansion`
- `settings.rs` — what a model's settings mean and the rules between them; `dag.rs` — models, their order, stages, what each reads and `--select`; `vars.rs` — `$key` variables in SQL
- `output_paths.rs` — where outputs are; `session.rs` — DataFusion sessions and memory limits

`connectors/` — opening sources as tables:
- `sources.rs` — opens the sources a command reads; `source_columns.rs` — folders whose files differ; `arrow_source.rs` — remote Arrow files; `excel.rs`; `sheet_source.rs` + `google_sheets.rs` (feature `google-sheets`)

`outputs/` — the Parquet outputs:
- `output.rs` — `Output`: whether a model is built, and reading it; `output_write.rs` — staging rows and putting them in place; `parquet_write.rs` — the only Parquet writer; `write_checks.rs` — column checks before a write
- `local_output.rs` — adding to and replacing directory outputs on a local disk; `remote_output.rs` — directory outputs in remote storage; `snapshot.rs` — keeping snapshots, rollback; `compact.rs`
- `state.rs` — the run state and what makes a model up to date
- `output_types.rs`, `partition_types.rs` — the types files are written and read with; `partition_case.rs` — partitions a disk that ignores case takes for one
- `row_cache.rs` — rows computed once, read several times; `executed_plans.rs` — the plans `--analyze` prints

`engine/` — what the commands do:
- `load.rs` — `load_project`: config, DAG, settings and every check at load
- `runner.rs` + `runner/` — `stages` (the loop, in crash-safe order), `build`, `write` (picks how), `merge` (`unique_key`), `partitions` (`lookback`, `refresh`), `publishing`, `testing` (`run --test`)
- `cluster.rs` + `cluster/remote.rs` — SELECTs on Ballista (feature `cluster`); `publish.rs` + `publish/postgres` (copies an output to Postgres)
- `watch.rs` — `run --watch`; `report.rs` — the printed run lines; `results.rs` — the `--results` file
- `query.rs` (and `Reader`, the context other commands read in), `as_of.rs` (`query --as-of`), `metrics.rs`, `compile.rs` (plans; Substrait with feature `substrait`), `gen.rs` — sample data
- `checks.rs` (column checks, freshness), `data_tests.rs` (SQL tests), `unit_tests.rs`, `test_select.rs` (`test --select`)

`describe/` — describing a project without changing it:
- `catalog.rs`, `lineage.rs`, `inspect.rs` + `inspect/` (`facts`, `suggest`)

Above the layers: `main.rs` — the clap CLI; `lib.rs` — the layers and the public names.

```

- [x] **Step 3: Update the convention.** In `CLAUDE.md` replace the line that starts "- Imports go one way:" with:

```markdown
- Imports go one way, towards the start of the list of layers (see Layout). `tests/it/layers.rs` names an import that breaks this. To fix it, move the shared item to an earlier layer; don't add an exception.
```

- [x] **Step 4: Tell contributors about the fast check.** In `docs/development.md`, after the paragraph that starts "`CLAUDE.md` maps the code", add:

````markdown
The modules of `src/` are in layers that import only downwards. `cargo test --test it layers::` checks
it; without building DataFusion, so does

```bash
mkdir -p target/layers && CARGO_MANIFEST_DIR="$PWD" rustc --test --edition 2021 -o target/layers/test tests/it/layers.rs && target/layers/test
```
````

- [x] **Step 5: Record the milestone.** At the end of `docs/roadmap.md` add:

```markdown
M57 to M59 turn pqflow into a library that other projects build on.

- [x] **M57 — Module layers.** The modules of `src/` are in eight layers (`util`, `storage`, `database`, `project`, `connectors`, `outputs`, `engine`, `describe`), and a module imports only its own layer and those under it. `tests/it/layers.rs` refuses an import that goes up and modules that import each other in a loop. Nothing a user sees changed. Limits: one crate, so the test enforces the layers and not the compiler; the public names are still the old flat ones, until M58.
```

In the roadmap section of `CLAUDE.md` write "(M1–M51 and M53–M57)", change the example to `M60`, and add:

```markdown
- [ ] **M58 — Library interface.** `Project::load(path)?.run(options)` returns results and events, and only the command line prints. Replaces the flat names in `lib.rs`.
- [ ] **M59 — Pluggable connectors.** `Source` and `Destination` traits with a registry, so another crate can add one. The built-in ones use the same traits, and `database` moves into `connectors`.
```

- [x] **Step 6: Check the documents.**

Run: `scripts/docs-test.sh && cargo test --locked --test it docs::`
Expected: every test passes.

- [x] **Step 7: Commit.**

```bash
git add CLAUDE.md docs && git commit -m "docs: describe the layers"
```

---

## After the last task

- [ ] Run the checks once more.
- [ ] See that existing tests changed only in paths. Run: `git diff main --stat -- tests`
  Expected: `layers.rs` (new), `main.rs`, `lock.rs`, `snapshots.rs`, `partition_types.rs`.
- [ ] Try the program: `cargo run -- gen-data && cargo run -- run --full && cargo run -- run`
  Expected: the second run prints every model as `up to date`.
- [ ] Open the pull request with CI's database, storage, cluster and Substrait workflows green. They build features this plan doesn't.
