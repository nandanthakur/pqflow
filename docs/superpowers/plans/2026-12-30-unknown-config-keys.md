# Unknown Keys in pqflow.toml Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A key at the top level of `pqflow.toml` that pqflow doesn't know gives a warning that names it, instead of being ignored without a word. This is the first of the two steps of [327](https://github.com/nandanthakur/pqflow/issues/327).

**Architecture:** A new module, `project/config/unknown.rs`, compares the top-level keys with the fields of `Config` as soon as the file is parsed. It asks serde for the fields, so there is no second list to keep.

**Tech Stack:** Rust, serde, and the `levenshtein` that DataFusion 56.0.0 exports. No new dependency.

---

**Done** on 2026-12-30, as written. The deliberate mistakes of task 1 were tried on the same code before the plan was written, not again.

## What happens today

Tried with the program of `main`, each with a model whose `id` isn't unique:

| In `pqflow.toml` | `run` and `test` |
|---|---|
| `[test.report]`, `[unit_test.a]`, `memory_limt`, `outputdir` | **both exit 0; "all 0 tests passed"** |
| `[source]` | an error, "missing field `sources`", which doesn't mention `source` |
| `[models.reprt]`, `[connections.x]` with `typ` | an error that names it |
| `[tests.reprt]`, `[tests.report]` with `idd` | `test` fails and names it; `run` exits 0 |

So only the top level lets a typo pass both commands.

## What it does then

```
warning: pqflow.toml: the unknown key 'test' is ignored; did you mean 'tests'? A later version will refuse it
```

- **A near name is suggested**, if at most one letter in three differs. Otherwise the warning lists all known keys. The issue asks for the list; with a suggestion it would only hide the answer.
- **The value is never shown**, only the name: somebody may have put a password there.
- The command goes on and exits as before. [What stays the same](../../compatibility.md) promises that a new version reads every file the one before accepted, so refusing it has to wait for a release that raises the middle number.
- The warning is sent before anything else is read, so `[source]` gets it above its error.
- `run --watch` prints it when it builds, not every second.

**To decide: what `pqflow test` does when a project has no tests at all.** The issue leaves this open. The plan prints `no tests defined` instead of `all 0 tests passed`, and changes nothing else: exit code 0, and the same event in `--events`. A warning would nag every new project that has no tests yet, and the typo has its own warning now.

## Not in this plan

- **The error**, the second step. The issue stays open for it, and case F07 of pqflow-testbed stays a gap until then, as it asks for a failure.
- A setting written below `[sources]`, such as `memory_limit = "1GB"`. TOML makes it a source with that path, so it isn't an unknown key.
- `[tests.reprt]`, which `pqflow run` doesn't look at. `pqflow test` names it.

## Files

| Task | Changed |
|---|---|
| 1 | new: `src/project/config/unknown.rs`, `tests/it/unknown_keys.rs`; `src/project/config.rs`, `src/project/config/header.rs`, `src/events/report.rs`, `tests/it/main.rs`, `docs/architecture.md` |
| 2 | `docs/configuration.md`, `docs/testing.md`, `docs/troubleshooting.md`, `docs/running.md`, `wiki/How-a-Run-Works.md`, `CHANGELOG.md` |

## Before you start

```bash
git fetch origin
git switch -c unknown-config-keys origin/main
```

To apply a diff below, save it to a file and run `git apply <file>`. Everything is compiled through `dev/run`. The commits are made only if the person you work for asked for them.

**The code below was compiled and tested together before this plan was written, and then taken out again.** `dev/run changed`, `dev/run interface` and `dev/run upgrade` passed. For this change, `changed` is the format, the lints, all tests that need no server, and the documentation.

---

### Task 1: Warn about them

**Files:** those of task 1 in the table above.

- [x] **Step 1: Write the failing tests**

Create `tests/it/unknown_keys.rs`:

```rust
//! A key at the top level of `pqflow.toml` that pqflow doesn't know: a warning names it, and
//! the command goes on. Its value is never shown, as it may be a password.

use crate::common::TempProject;
use std::process::Command;

const TWICE: &str = "SELECT 1 AS id UNION ALL SELECT 1";

fn project(config: &str) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", config);
    project.write("models/report.sql", TWICE);
    project
}

/// Whether the command succeeded, what it printed, and its warnings.
fn pqflow(config: &str, command: &str) -> (bool, String, Vec<String>) {
    let project = project(config);
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .arg(command)
        .output()
        .unwrap();
    let text = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    let warnings = text.lines().filter_map(|l| l.strip_prefix("warning: "));
    let warnings = warnings.map(String::from).collect();
    (out.status.success(), text, warnings)
}

fn did_you_mean(key: &str, known: &str) -> String {
    format!(
        "pqflow.toml: the unknown key '{key}' is ignored; did you mean '{known}'? A later \
         version will refuse it"
    )
}

#[test]
fn a_misspelled_table_gives_a_warning_and_the_command_goes_on() {
    let config = "[sources]\n[test.report]\nid = [\"unique\"]\n";
    for command in ["run", "test", "dag"] {
        let (ok, text, warnings) = pqflow(config, command);
        assert!(ok, "{command}: {text}");
        assert_eq!(warnings, [did_you_mean("test", "tests")], "{command}");
    }
}

#[test]
fn every_unknown_key_has_a_warning_with_the_nearest_known_one() {
    for (key, known) in [
        ("memory_limt", "memory_limit"),
        ("remote_locks", "remote_lock"),
        ("outputdir", "output_dir"),
        ("Vars", "vars"),
    ] {
        let config = format!("{key} = 1\nmetric = 1\n[sources]\n");
        let (ok, text, mut warnings) = pqflow(&config, "dag");
        assert!(ok, "{text}");
        warnings.sort();
        let mut expected = [did_you_mean(key, known), did_you_mean("metric", "metrics")];
        expected.sort();
        assert_eq!(warnings, expected);
    }
}

#[test]
fn a_key_like_no_other_gets_the_list_and_its_value_is_not_shown() {
    let (ok, text, warnings) = pqflow("password = \"hunter2\"\n[sources]\n", "dag");
    assert!(ok, "{text}");
    assert_eq!(
        warnings,
        [
            "pqflow.toml: the unknown key 'password' is ignored; the known ones are output_dir, \
             models, tests, metrics, unit_tests, memory_limit, cluster, keep_snapshots, \
             remote_lock, exact_decimals, compression, max_row_group_size, \
             bloom_filter_columns, statistics, max_page_rows, writer_version, vars, sources or \
             connections. A later version will refuse it"
        ]
    );
    assert!(!text.contains("hunter2"), "{text}");
}

#[test]
fn the_warning_comes_before_an_error_that_the_typo_causes() {
    let (ok, text, warnings) = pqflow("[source]\n", "run");
    assert!(!ok && text.contains("missing field `sources`"), "{text}");
    assert_eq!(warnings, [did_you_mean("source", "sources")]);
}

#[test]
fn no_known_key_gives_a_warning() {
    let config = r#"
output_dir = "out"
memory_limit = "1GB"
keep_snapshots = 1
remote_lock = false
exact_decimals = false
compression = "zstd(3)"
max_row_group_size = 1000
bloom_filter_columns = ["id"]
statistics = "page"
max_page_rows = 1000
writer_version = "1.0"
[sources]
[connections]
[models.report]
tags = ["a"]
[tests.report]
id = ["not_null"]
[metrics.n]
table = "report"
expression = "count(*)"
[unit_tests.one]
model = "report"
expect = [{ id = 1 }, { id = 1 }]
[cluster]
scheduler = "df://localhost:50050"
[vars]
test = "anything"
"#;
    let (ok, text, warnings) = pqflow(config, "dag");
    assert!(ok, "{text}");
    assert!(warnings.is_empty(), "{warnings:?}");
}

#[test]
fn test_says_when_a_project_has_no_tests() {
    let (ok, text, _) = pqflow("[sources]\n", "test");
    assert!(ok, "{text}");
    assert_eq!(text, "no tests defined\n");
    // A table without a check counts as none.
    let (ok, text, _) = pqflow("[sources]\n[tests.report]\n", "test");
    assert!(ok, "{text}");
    assert_eq!(text, "no tests defined\n");
}
```

And name it in `tests/it/main.rs`:

```diff
--- a/tests/it/main.rs
+++ b/tests/it/main.rs
@@ -127,6 +127,7 @@ mod structure;
 mod substrait;
 mod test_select;
 mod unit_tests;
+mod unknown_keys;
 mod upgrade;
 mod value_checks;
 mod vars;
```

- [x] **Step 2: Run them to see them fail**

Run: `dev/run test --test it unknown_keys::`

Expected: 5 of the 6 fail. `no_known_key_gives_a_warning` passes: it is there for a list of keys that is too short.

- [x] **Step 3: Write the check**

Create `src/project/config/unknown.rs`:

```rust
//! Keys at the top level of `pqflow.toml` that pqflow doesn't know, such as `[test.orders]`.
//! They were always ignored, so for now they only give a warning (docs/compatibility.md).
//! The tables below the top level refuse theirs with `deny_unknown_fields`.
//!
//! The known keys are the fields of `Config`, asked of serde, so there is no list to keep.

use super::header::one_of;
use super::Config;
use crate::events::event::Events;
use datafusion::common::utils::datafusion_strsim::levenshtein;
use serde::de::value::Error;
use serde::de::{Deserializer, Error as _, Visitor};
use serde::{forward_to_deserialize_any, Deserialize};

/// Read before serde sees the rest, so they aren't fields that it fills.
const READ_APART: [&str; 2] = ["sources", "connections"];

/// Known only to be refused with a better message.
const REFUSED: &str = "encodings";

/// Only names a key: its value may be a secret.
pub(super) fn warn(table: &toml::Table, events: &Events) {
    let known = [fields_of_config(), &READ_APART].concat();
    for key in table.keys().filter(|key| !known.contains(&key.as_str())) {
        let known: Vec<&str> = known.iter().copied().filter(|k| *k != REFUSED).collect();
        let hint = match nearest(key, &known) {
            Some(name) => format!("did you mean '{name}'?"),
            None => format!("the known ones are {}.", one_of(&known)),
        };
        events.warn(format!(
            "pqflow.toml: the unknown key '{key}' is ignored; {hint} A later version will \
             refuse it"
        ));
    }
}

/// The name that `key` is a misspelling of: at most one letter in three differs.
fn nearest<'a>(key: &str, known: &[&'a str]) -> Option<&'a str> {
    let most = (key.chars().count() / 3).max(1);
    let distances = known.iter().map(|name| (levenshtein(key, name), *name));
    let (distance, name) = distances.min_by_key(|(distance, _)| *distance)?;
    (distance <= most).then_some(name)
}

fn fields_of_config() -> &'static [&'static str] {
    let mut fields: &[&str] = &[];
    // Always an error: it has the names by then, and there is nothing to read.
    let _ = Config::deserialize(FieldNames(&mut fields));
    fields
}

/// Keeps the names of the fields that a struct asks for.
struct FieldNames<'a>(&'a mut &'static [&'static str]);

impl<'de> Deserializer<'de> for FieldNames<'_> {
    type Error = Error;

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        *self.0 = fields;
        self.deserialize_any(visitor)
    }

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        Err(Error::custom("only the names of the fields are read"))
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map enum identifier
        ignored_any
    }
}
```

- [x] **Step 4: Use it, print the new line for no tests, and name the module**

`docs/architecture.md` is in this commit, as a test wants every module named there.

```diff
--- a/docs/architecture.md
+++ b/docs/architecture.md
@@ -55,7 +55,7 @@ between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/lay
 - `object_copy.rs` — copying an object, in parts when S3 finds it too large; `azure_copy.rs` — waiting for a copy that Azure finishes later
 
 `project/` — what a project says:
-- `config.rs` + `config/` — `pqflow.toml`, one module per table: `sources` (`sources/parse`, and `sources/file_format`, which destinations share), `models` (the one list of model settings), `header` (`-- pqflow:` lines), `tests`, `cluster`, `publish`, `connections` (puts each named one where it is used, so nothing after it knows of names), `vars`, `values`, `expansion`
+- `config.rs` + `config/` — `pqflow.toml`, one module per table: `sources` (`sources/parse`, and `sources/file_format`, which destinations share), `models` (the one list of model settings), `header` (`-- pqflow:` lines), `tests`, `cluster`, `publish`, `connections` (puts each named one where it is used, so nothing after it knows of names), `vars`, `values`, `expansion`, `unknown` (warns about a top-level key that isn't known)
 - `connector.rs` — the traits of a source and a destination type, and `Connectors`, the types a project can name; `connector/settings.rs` — the keys one of them reads
 - `settings.rs` — what a model's settings mean and the rules between them; `dag.rs` — models, their order, stages and what each reads; `selector.rs` — which models `--select` picks; `vars.rs` — `$key` variables in SQL; `history.rs` — the columns that `keep_history` adds to an output
 - `files.rs` — `ProjectFiles`: where the text of the config, the models and the SQL tests comes from, a folder with its subfolders or the program that uses the library
--- a/src/events/report.rs
+++ b/src/events/report.rs
@@ -154,6 +154,7 @@ impl Lines {
             Event::NoTests { why } => why.clone(),
             // The command's error says how many failed.
             Event::TestsFinished(counts) if counts.failed > 0 => return None,
+            Event::TestsFinished(counts) if counts.ran() == 0 => "no tests defined".to_string(),
             Event::TestsFinished(counts) => {
                 format!("all {} tests passed{}", counts.ran(), counts.warnings())
             }
@@ -318,5 +319,7 @@ mod tests {
         let passed = Line::Out("all 3 tests passed, 1 warning".to_string());
         assert_eq!(finished(counts(2, 1, 0, 0)), Some(passed));
         assert_eq!(finished(counts(2, 0, 1, 0)), None);
+        let none = Line::Out("no tests defined".to_string());
+        assert_eq!(finished(counts(0, 0, 0, 0)), Some(none));
     }
 }
--- a/src/project/config.rs
+++ b/src/project/config.rs
@@ -12,6 +12,7 @@ mod models;
 mod publish;
 mod sources;
 mod tests;
+mod unknown;
 mod values;
 pub(crate) mod vars;
 
@@ -143,6 +144,7 @@ impl Config {
         events: &Events,
     ) -> Result<Self> {
         let mut table: toml::Table = parse_toml(text)?;
+        unknown::warn(&table, events);
         warn_written_passwords(&table, events);
         let named = connections::fill_in(&mut table, connectors)?;
         expand_table(&mut table, connectors, &named, &lookup)?;
--- a/src/project/config/header.rs
+++ b/src/project/config/header.rs
@@ -33,7 +33,7 @@ pub fn header_keys() -> Vec<&'static str> {
 }
 
 /// `a, b, c or d`
-fn one_of(names: &[&str]) -> String {
+pub(super) fn one_of(names: &[&str]) -> String {
     match names.split_last() {
         Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
         None => String::new(),
```

- [x] **Step 5: Run the tests to see them pass**

Run: `dev/run test --test it unknown_keys::` and `dev/run check`

Expected: 6 passed, and no warning from clippy.

- [x] **Step 6: Check that the tests notice mistakes**

Make each change, run `dev/run test --test it unknown_keys::`, and undo it. All were tried:

| Mistake | Tests that fail |
|---|---|
| `connections` left out of `READ_APART` | `no_known_key_gives_a_warning`, `a_key_like_no_other…` |
| a name is always suggested, however far (`most * 100`) | `a_key_like_no_other…` |
| never suggested (`distance < 1`) | `a_misspelled_table…`, `every_unknown_key…`, `the_warning_comes_before…` |
| `encodings` listed, though `pqflow.toml` refuses it | `a_key_like_no_other…` |
| the warning sent after the sources are read | `the_warning_comes_before…` |
| the value shown with the name | the four with an unknown key |

- [x] **Step 7: Commit**

```bash
git add src tests docs/architecture.md
git commit -m "fix: warn about a key of pqflow.toml that isn't known"
```

---

### Task 2: Documentation

**Files:** those of task 2 in the table above.

- [x] **Step 1: Change the pages and the changelog**

The changelog has it under "Deprecated", the first step of "How something goes away".

````diff
--- a/CHANGELOG.md
+++ b/CHANGELOG.md
@@ -14,6 +14,11 @@ those that use the time (the third and the first entry under "Fixed"). To go bac
 tests out of their subfolders and remove `tags`: 0.4.1 refuses both. It ignores `exact_decimals` without a warning, so cast
 the numbers first. The outputs can stay.
 
+### Deprecated
+- A key or a table at the top level of `pqflow.toml` that pqflow doesn't know, such as `[test.orders]` instead of
+  `[tests.orders]`, was ignored without a word, so its checks never ran. Now a warning names it and the nearest known one.
+  **A later version will refuse it**: correct it, or remove it if it is yours ([Configuration](docs/configuration.md))
+
 ### Added
 - Models and SQL tests can be in subfolders of `models/` and `data_tests/`. The folder isn't part of the name, so moving a
   file builds nothing again. The catalog has the file of each in the new `path` ([Folders](docs/models.md#folders))
@@ -29,6 +34,8 @@ the numbers first. The outputs can stay.
 ### Changed
 - A link in `models/` or `data_tests/` to a folder with `.sql` files gives a warning, as they aren't read
   ([Folders](docs/models.md#folders))
+- `pqflow test` prints `no tests defined` instead of `all 0 tests passed` when a project has none. It still exits with 0
+  ([Data tests](docs/testing.md#data-tests))
 
 ### Fixed
 - A model that uses `now()` or `current_date` was skipped while its sources stayed the same, so an invoice that became
--- a/docs/configuration.md
+++ b/docs/configuration.md
@@ -85,6 +85,10 @@ a [Google Sheet](sources.md#google-sheets) and takes only `type`, `url`, `sheet`
 `exact_decimals` is `true` or `false`, the default: whether a number with a point is a `DECIMAL` where it is calculated with
 one ([exact amounts](models.md#for-the-whole-project-exact_decimals)). Changing it builds every table once.
 
+A key or a table at the top level that pqflow doesn't know is ignored with a warning, which names the known one that is
+nearest: `[test.stg_orders]` instead of `[tests.stg_orders]` would otherwise pass for a project whose checks run. A later
+version will refuse it, so don't keep settings of your own there. Further down, an unknown key is an error already.
+
 | Model setting | Values | Default |
 |---------------|--------|---------|
 | `partition_by` | column names ([some characters](models.md#partitioned-output) can't be in them) | none: one `.parquet` file |
--- a/docs/running.md
+++ b/docs/running.md
@@ -342,7 +342,7 @@ These come from some:
 | `retrying` | `model`, `why`: its build is tried once more. A lost [database](sources.md#databases) can send it three times for a model, a lost cluster query once |
 | `tested` | `kind`, `name`, `status`, `failing_rows`, `error`, as in the results file |
 | `not_built`, `not_published` | `model`, and `why`: a [failed test](testing.md#test-during-the-run) holds it back |
-| `tests_finished` | `passed`, `warned`, `failed`, `not_run`: the end of `pqflow test` |
+| `tests_finished` | `passed`, `warned`, `failed`, `not_run`: the end of `pqflow test`. All are 0 in a project without tests |
 | `no_tests` | `why` |
 | `snapshot_kept` | `model`, `path` below the output directory |
 | `planned`, `placed`, `analyzed` | `model`, and what `--explain` and `--analyze` print: `plan`; `on_cluster` and `why`; `label` and `plan` |
--- a/docs/testing.md
+++ b/docs/testing.md
@@ -24,6 +24,9 @@ Run them with `pqflow test` after `pqflow run`. Each check becomes a SQL query t
 returns the bad rows, and it passes when that query returns nothing. A failure prints its
 query so you can run it yourself, and `pqflow test` exits non-zero so CI notices.
 
+A project without a test gets `no tests defined`, and exit code 0. If yours has some, look for a warning about an unknown
+key such as `[test.stg_orders]`: the table is called `tests`.
+
 Write the table's name as the project does. The printed query has it in lower case, as a query reads `Top`
 as `top`. So a check of `Top` can't run in a project that also has a `top`: rename one.
 
--- a/docs/troubleshooting.md
+++ b/docs/troubleshooting.md
@@ -140,3 +140,7 @@ by `pqflow run`; old ones are pruned once more than `keep_snapshots` exist.
 
 **`warning: [models].order is ignored`.** Run order is now worked out from the SQL.
 Delete the old `[models] order = [...]` line.
+
+**`warning: pqflow.toml: the unknown key 'x' is ignored`.** Nothing reads that key or table at the top level, so what is
+under it has no effect: checks under `[test.orders]` never run. Correct the name, or remove it if it is yours. A later
+version will refuse it ([Configuration](configuration.md)).
--- a/wiki/How-a-Run-Works.md
+++ b/wiki/How-a-Run-Works.md
@@ -21,7 +21,7 @@ flowchart TD
 
 ## Before anything is written
 
-Loading a project checks all of it: every setting, the rules between settings, the graph, the tests and metrics. A typo in one model fails before another is built.
+Loading a project checks all of it: every setting, the rules between settings, the graph, the tests and metrics. A typo in one model fails before another is built. Only a key at the top level of `pqflow.toml` that pqflow doesn't know gets by, with a warning.
 
 Then, in this order, `run`:
 
````

- [x] **Step 2: Check everything the change can affect**

Run: `dev/run changed`, `dev/run interface` and `dev/run upgrade`

Expected: all pass, and no page is reported as left out.

- [x] **Step 3: Commit**

```bash
git add docs wiki CHANGELOG.md
git commit -m "docs: say what happens to a key that isn't known"
```

The pull request says `Part of #327`, not `Closes`, as the error is still to come.

## After the merge

- Issue 327: a comment that the warning is in, and that the error waits for the release that raises the middle number.
- pqflow-testbed: nothing. F07 stays `no error` in `gaps.md`, which is true.
