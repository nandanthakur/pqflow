# Rows That Go Missing, and Names in a UNION Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The documentation, and the warning that recommends `--full-refresh`, say when rows are lost ([333](https://github.com/nandanthakur/pqflow/issues/333)). The documentation says how to write a `UNION` that DataFusion 56.0.0 refuses as ambiguous ([335](https://github.com/nandanthakur/pqflow/issues/335)).

**Architecture:** Documentation, and a few words in one warning. What pqflow does stays the same.

**Tech Stack:** Markdown; one string in Rust. No new dependency.

---

**Done** on 2026-12-30, as written. `dev/run changed` has run since with every suite, and passed.

## What was tried

Each with the program of `main`:

| Case | Result |
|---|---|
| The `keep_history` example, with an order from before the customer's first version | the order is missing |
| The same with `is_first`, and with a `LEFT JOIN` | the order has the first city, and an empty one |
| An append model whose source keeps only the newest row, with `--full-refresh` or a changed variable | rows 1, 2, 3 become row 3 |
| `rollback` after that, with `keep_snapshots` set | rows 1, 2, 3 are back |
| **A `refresh` model with `--include-frozen`, whose source lost a day** | the day is removed |
| **A `keep_history` model with `--full-refresh`, whose source has another value under an old `updated_at`** | the old version has the new value; a normal run leaves it alone |
| The `UNION` of 335, and an `EXCEPT` with a `0` | "would be ambiguous"; with names in the second part, the `UNION` is right |

The two in bold aren't in the issues. The first was found while writing this plan, the second in the review of pqflow-testbed.

## The warning

Issue 333 says "perhaps" here. The plan does it, because pqflow itself recommends the command that loses the rows:

```
... run `pqflow run --select fct --full-refresh` to rebuild them from what the source still has
```

The same words serve for `--include-frozen`. Models with `keep_history` have words of their own already ("to write those again that the source still has"). The text of a warning isn't promised, so nothing breaks.

## Not in this plan

- **The test for the `UNION`** that 335 asks for. It can only pass with a DataFusion that has the fix, which according to the issue 56.1.0 doesn't. The issue stays open for it.
- A question before `--full-refresh` drops rows, or a count of them. pqflow doesn't know what the source had.

## Files

| Task | Changed |
|---|---|
| 1 | `src/engine/runner/run_loop.rs`, `tests/it/changed_sql.rs` |
| 2 | `docs/models.md`, `docs/commands.md`, `docs/production.md`, `docs/troubleshooting.md`, `wiki/FAQ.md`, `CHANGELOG.md` |

## Before you start

```bash
git fetch origin
git switch -c say-when-rows-are-lost origin/main
```

To apply a diff below, save it to a file and run `git apply <file>`. The commits are made only if the person you work for asked for them.

**The diffs below were tried together before this plan was written, and then taken out again.** `dev/run check`, `dev/run test` and the documentation checks (`dev/run exec scripts/docs-test.sh`) passed. The suites with servers have not run.

---

### Task 1: Say it in the warning

**Files:** those of task 1 in the table above.

- [x] **Step 1: Change what the tests expect**

```diff
--- a/tests/it/changed_sql.rs
+++ b/tests/it/changed_sql.rs
@@ -68,7 +68,8 @@ fn run(project: &TempProject, args: &[&str]) -> (bool, Vec<String>, String) {
 fn old_rows() -> Vec<String> {
     vec![
         "the SQL of model 'fct' has changed, but its existing rows were written by the old \
-         SQL; run `pqflow run --select fct --full-refresh` to rebuild them"
+         SQL; run `pqflow run --select fct --full-refresh` to rebuild them from \
+         what the source still has"
             .to_string(),
     ]
 }
@@ -76,7 +77,8 @@ fn old_rows() -> Vec<String> {
 fn frozen_partitions() -> Vec<String> {
     vec![
         "the SQL of model 'fct' has changed, but its frozen partitions were written by the \
-         old SQL; run `pqflow run --select fct --include-frozen` to rebuild them"
+         old SQL; run `pqflow run --select fct --include-frozen` to rebuild them \
+         from what the source still has"
             .to_string(),
     ]
 }
```

- [x] **Step 2: Run them to see them fail**

Run: `dev/run test --test it changed_sql::`

Expected: 5 of the 10 fail.

- [x] **Step 3: Change the warning**

```diff
--- a/src/engine/runner/run_loop.rs
+++ b/src/engine/runner/run_loop.rs
@@ -689,7 +689,7 @@ fn warn_of_old_rows(events: &Events, records: &mut [ModelResult], model: &Model)
     let name = &model.name;
     let effect = match model.keep_history {
         true => "write those again that the source still has",
-        false => "rebuild them",
+        false => "rebuild them from what the source still has",
     };
     let warning = format!(
         "the SQL of model '{name}' has changed, but its {rows} were written by the old SQL; \
```

- [x] **Step 4: Run the tests to see them pass**

Run: `dev/run test --test it changed_sql::` and `dev/run check`

Expected: 10 passed, and no warning from clippy.

- [x] **Step 5: Commit**

```bash
git add src tests
git commit -m "fix: say that a rebuild has only what the source still has"
```

---

### Task 2: Documentation

**Files:** those of task 2 in the table above.

- [x] **Step 1: Change the pages and the changelog**

````diff
--- a/CHANGELOG.md
+++ b/CHANGELOG.md
@@ -36,6 +36,8 @@ the numbers first. The outputs can stay.
   ([Folders](docs/models.md#folders))
 - `pqflow test` prints `no tests defined` instead of `all 0 tests passed` when a project has none. It still exits with 0
   ([Data tests](docs/testing.md#data-tests))
+- The warning about an incremental model whose SQL changed says that `--full-refresh` and `--include-frozen` rebuild it from
+  what the source still has. Rows that are gone there are dropped ([Incremental models](docs/models.md#incremental-models))
 
 ### Fixed
 - A model that uses `now()` or `current_date` was skipped while its sources stayed the same, so an invoice that became
--- a/docs/commands.md
+++ b/docs/commands.md
@@ -10,7 +10,7 @@ Every command and flag. The [README](../README.md) has the short list.
 | `pqflow run -j <N>` | Builds at most N models at once (default: one per CPU) |
 | `pqflow run --watch` | Rebuilds what changes until you press Ctrl-C ([watch mode](running.md#watch-mode)) |
 | `pqflow run --full` | Runs every selected model, even one that is up to date; incremental models still add to their output |
-| `pqflow run --full-refresh` | Rebuilds incremental models from scratch (`refresh` models: refreshes every partition that is not frozen; `keep_history` models: keeps the history) |
+| `pqflow run --full-refresh` | Rebuilds incremental models from scratch, [without the rows that the source no longer has](models.md#incremental-models) (`refresh` models: refreshes every partition that is not frozen; `keep_history` models: keeps the history) |
 | `pqflow run --include-frozen` | Also rebuilds the frozen partitions of `refresh` models ([tiered refresh](models.md#tiered-refresh-refresh)) |
 | `pqflow run --test` | Also runs the tests of the models: one that fails isn't published, and what reads it isn't built ([test during the run](testing.md#test-during-the-run)) |
 | `pqflow run --vars key=value` | Sets a model variable `$key`; repeatable. Also on `compile`, `query` and `test` ([variables](models.md#variables)) |
--- a/docs/models.md
+++ b/docs/models.md
@@ -19,6 +19,7 @@ Every `.sql` file in `models/` is a model, also in subfolders at any depth ([Fol
 - [Variables](#variables)
 - [Exact amounts](#exact-amounts)
   - [For the whole project: `exact_decimals`](#for-the-whole-project-exact_decimals)
+- [Names in a UNION](#names-in-a-union)
 
 ## Names
 A model has the name of its file, and SQL reads it by that name: `FROM Top` reads `models/Top.sql`. Without quotes,
@@ -131,11 +132,16 @@ By default this is append-only, like dbt's basic incremental mode:
   fails before writing anything, naming the column, if they don't. To let a model grow
   new columns instead, see `on_schema_change` below.
 
+**`--full-refresh` drops the rows that the source no longer has.** The output then has only what the SELECT returns today. If
+the source keeps only the newest rows, as a log that is rotated does, the older ones are gone. Set
+[`keep_snapshots`](outputs.md#snapshots-and-rollback) first, so that you can go back, or keep them for good with
+[`keep_history`](#keeping-the-history-of-a-row-keep_history), which needs a `unique_key`.
+
 When the SQL has changed since the model's last run and older rows stay, the run says so once and
 goes on:
 
 ```
-warning: the SQL of model 'fct' has changed, but its existing rows were written by the old SQL; run `pqflow run --select fct --full-refresh` to rebuild them
+warning: the SQL of model 'fct' has changed, but its existing rows were written by the old SQL; run `pqflow run --select fct --full-refresh` to rebuild them from what the source still has
 ```
 
 It is also in the [results file](running.md#results-file). `lookback` models warn when they have
@@ -293,10 +299,26 @@ FROM orders o JOIN customer_history c ON c.customer_id = o.customer_id
   AND o.ordered_at >= c.valid_from AND (o.ordered_at < c.valid_to OR c.valid_to IS NULL)
 ```
 
+**This leaves out an order from before the customer's first version**, which begins at the `updated_at` that the row had on
+the first run. A customer who last changed in March has no version for an order of February. Nobody knows where they lived
+then, so choose: a `LEFT JOIN` keeps the order with an empty city, and this counts the first version for the time before it:
+
+```sql
+SELECT o.order_id, c.city
+FROM orders o
+JOIN (
+  SELECT *, valid_from = min(valid_from) OVER (PARTITION BY customer_id) AS is_first FROM customer_history
+) c ON c.customer_id = o.customer_id
+  AND (o.ordered_at >= c.valid_from OR c.is_first) AND (o.ordered_at < c.valid_to OR c.valid_to IS NULL)
+```
+
 - **The output is never rebuilt**, as the source doesn't have the old versions any more. `--full-refresh` and a changed
   `[vars]` value read the whole SELECT, write the versions that it has again, add those that are missing, and keep all
   others. To start a new history, delete the output, or move it away. **It is the only copy**, so have a backup or set
   [`keep_snapshots`](outputs.md#snapshots-and-rollback).
+- **`--full-refresh` can change the past.** If the source now has another value under the `updated_at` of an old version, it
+  replaces what the version had. So does a changed `[vars]` value. A normal run reads only rows from the newest `updated_at`
+  on, so it leaves older versions alone.
 - **Deleted rows** end instead of leaving the output. With `delete_when`, the last version ends at the `updated_at` of the row
   that meets the condition, and that row isn't kept. With `delete_missing`, it ends at the time of the run, in UTC, for which
   `updated_at` has to be a timestamp or a date. A row that comes back with a newer `updated_at` starts a new version.
@@ -403,7 +425,8 @@ whole days (`"1 day"` works); `every` can also be `"run"`. The `within` values m
 - **`--full-refresh`** refreshes every partition that is not frozen, due or not, and
   never rebuilds the whole output or removes frozen partitions (the first run is the only
   full build). **`--include-frozen`** makes frozen partitions due too, so one that
-  changed is rewritten and one that did not keeps its files; it can be combined with
+  changed is rewritten, one that did not keeps its files, and one that the source no longer
+  has is removed; it can be combined with
   `--full-refresh`, and has no effect on models without `refresh`.
 
 The run line reports `checked 9, rewrote 2, 7 unchanged`: due partitions (including new
@@ -472,7 +495,8 @@ other commands use the `[vars]` defaults only.
 - **State.** The values a model uses (its own, and those of the views it reads) are part
   of its fingerprint, so changing one rebuilds that model and everything downstream; a
   model that doesn't use it stays skipped. An *incremental* model whose values changed
-  is rebuilt whole, as `--full-refresh` would, so `--vars start=2026-01-01` backfills
+  is rebuilt whole, as `--full-refresh` would, which [drops the rows that the source no longer has](#incremental-models).
+  So `--vars start=2026-01-01` backfills
   instead of appending after the old watermark, also when the first run with them failed; the same goes for an incremental model
   that reads a table rebuilt for that reason. Values are written to `.pqflow-state.toml` and shown in errors, so
   don't pass secrets through `--vars`. A `refresh` model is never rebuilt whole:
@@ -511,3 +535,16 @@ It holds for models, checks, metrics, unit tests and `pqflow query`.
 - **Turning it on or off** builds every table once, as the numbers of any can change. An incremental model keeps the rows it
   has. If the type of a column changes, it fails and asks for `--full-refresh`, which needs all rows to be in the source
   still; to keep the type instead, cast the column to `DOUBLE`.
+
+## Names in a UNION
+In a `UNION`, name the columns of every part, not only of the first:
+
+```sql
+SELECT day, euros, 0 AS earned FROM paid
+UNION ALL
+SELECT day, 0 AS euros, euros AS earned FROM earned
+```
+
+Without the names, `SELECT day, 0, euros FROM earned` fails with `Schema contains qualified field name earned.euros and
+unqualified field name euros which would be ambiguous`: DataFusion gives the `0` the name that the first part has at that
+place, and `earned` has a column `euros` already. `EXCEPT` does the same.
--- a/docs/production.md
+++ b/docs/production.md
@@ -289,8 +289,8 @@ that share a table overwrite each other's rows.
 | You need to… | Run | What happens |
 |--------------|-----|--------------|
 | rebuild one model and what depends on it | `pqflow run --select model+ --full` | only those models, ignoring the run state; incremental ones still add to their output |
-| restart incremental models after changing their SQL | `pqflow run --full-refresh` | each incremental model is rebuilt whole (a `refresh` model refreshes every partition that isn't frozen, and a `keep_history` model keeps its history) |
-| reprocess a different date range | `pqflow run --vars start_date=2026-06-01` | an incremental model whose values changed is rebuilt whole |
+| restart incremental models after changing their SQL | `pqflow run --full-refresh` | each incremental model is rebuilt whole, [without the rows that the source no longer has](models.md#incremental-models) (a `refresh` model refreshes every partition that isn't frozen, and a `keep_history` model keeps its history) |
+| reprocess a different date range | `pqflow run --vars start_date=2026-06-01` | an incremental model whose values changed is rebuilt whole, as with `--full-refresh` |
 | … on a `refresh` model | add `--include-frozen` | without it, only partitions due under the tiers see the new value; frozen ones keep the old rows |
 | pick up corrections to old partitions of a `refresh` model | `pqflow run --include-frozen` | frozen partitions are compared and rewritten if they changed |
 
@@ -421,7 +421,7 @@ open partition buffers a row group, and the files get only slightly larger.
 
 **An incremental append failed a schema check.** The SELECT's columns no longer match the
 existing output. Nothing was written. Either run `pqflow run --select <model> --full-refresh`
-to rebuild it, or, if the change only adds columns, set
+to rebuild it, which drops the rows that the source no longer has, or, if the change only adds columns, set
 `on_schema_change = "append_new_columns"` ([adding columns](models.md#adding-columns-on_schema_change)).
 
 **The state file is unreadable.** `pqflow run` stops before building anything. Run
--- a/docs/troubleshooting.md
+++ b/docs/troubleshooting.md
@@ -144,3 +144,7 @@ Delete the old `[models] order = [...]` line.
 **`warning: pqflow.toml: the unknown key 'x' is ignored`.** Nothing reads that key or table at the top level, so what is
 under it has no effect: checks under `[test.orders]` never run. Correct the name, or remove it if it is yours. A later
 version will refuse it ([Configuration](configuration.md)).
+
+**`Schema contains qualified field name x.y and unqualified field name y which would be ambiguous`.** Often from a `UNION`
+whose second part has a value without a name, such as `0`. Name the columns of every part
+([Names in a UNION](models.md#names-in-a-union)).
--- a/wiki/FAQ.md
+++ b/wiki/FAQ.md
@@ -20,7 +20,7 @@ A plain incremental model appends. A changed row with a newer `updated_at` is ad
 
 ### I changed an incremental model's SQL. What now?
 
-Run `pqflow run --select <model> --full-refresh`. Existing rows aren't recomputed otherwise, and `--full` doesn't do it either. The run after the change warns when rows written by the old SQL stay.
+Run `pqflow run --select <model> --full-refresh`. Existing rows aren't recomputed otherwise, and `--full` doesn't do it either. The run after the change warns when rows written by the old SQL stay. The rebuilt output has only what the source still has: if older rows are gone there, set `keep_snapshots` first, or don't rebuild.
 
 ### Can I undo a run?
 
````

- [x] **Step 2: Check everything the change can affect**

Run: `dev/run changed`

Expected: all pass. `dev/affected.map` asks for every storage, cluster and database suite, because task 1 touches `run_loop.rs`, so it takes 12 to 14 minutes.

- [x] **Step 3: Commit**

```bash
git add docs wiki CHANGELOG.md
git commit -m "docs: say when rows are lost, and to name the columns of a UNION"
```

The pull request says `Closes #333` and `Part of #335`.

## After the merge

pqflow-testbed: nothing. E17 stays a gap in `gaps.md` until DataFusion's fix is in.
