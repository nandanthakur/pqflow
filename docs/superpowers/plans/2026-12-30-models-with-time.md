# Models that Ask for the Time Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A model whose result depends on the time isn't skipped as up to date any more: one with `now()` is built on every run, one with `current_date` once a day ([328](https://github.com/nandanthakur/pqflow/issues/328)).

**Architecture:** A new module, `util/clock.rs`, finds the functions in the parsed SQL when the project is loaded. The run asks for them, through views too, where it decides what to skip. The state file gets the day of the last build, only for models that ask for the day.

**Tech Stack:** Rust, DataFusion 56.0.0 and its sqlparser 0.63.0. No new dependency.

---

**Done** on 2026-12-30. One difference: the line in `docs/architecture.md` went into the first commit, as a test wants each new module named there. `dev/run changed` has run as a whole since, and passed.

## What happens today

`SELECT id, due < now() AS late FROM invoices` is built once, and then skipped until a source file changes. An invoice that becomes overdue overnight is missing from the report, and nothing says so. The same holds for `current_date`, and for a table that reads a view with either.

## The rule

| In the model's SQL, or in a view it reads | Built |
|---|---|
| `now()`, `current_timestamp`, `current_time` | on every run |
| `current_date`, `today()`, `CAST(now() AS DATE)`, `date_trunc('month', now())` | on the first run of each day, in UTC |
| a column of the outermost `SELECT` that is just `now()` | as without it |

**The last line answers the issue's question about cost without a setting.** `now() AS loaded_at` is common, and with a plain rule every such model, all that read it, and their publishing would run each time. But it says when the table was built, and a skipped table still says that correctly.

It also keeps a harmful case out: an incremental model with `now() AS seen_at` as its `updated_at` adds all rows of its source whenever it runs. Two models of pqflow-testbed do that on purpose, to note what each delivery had (`product_sightings`, `segment_sightings`). Built on every run, they would grow each time.

- It holds only in the outermost `SELECT` of a table. In a `WITH`, a subquery or a view, the rest of the SQL can compare the column, so there it counts. That errs on the side of building too often, never too rarely. The way out is to move the column.
- `current_date AS day` does count: a report of today is another one tomorrow, and it costs one build a day.
- `random()` and `uuid()` don't count, as the issue proposes.
- `delete_when` with a time doesn't either: it is only compared with new rows.

**To decide: is this rule enough, or do you want a setting to go on skipping?** I would leave it out until somebody needs it: whoever has a model that is built too often can use `current_date` or move the column.

## What changes for users

- **Models with `now()` are built on every run**, with all tables that read them, and are published again. An incremental model only looks for new rows; if there are none, what reads it is skipped.
- **Models with `current_date` are built once by the upgrade**, as the state has no day for them yet, and then once a day. All others stay up to date: no fingerprint changes.
- The state file has a new optional key, `day`, for the second kind only. pqflow 0.4.1 ignores it, so going back works. The version of the file stays 2.
- The Rust interface stays the same.
- `run --watch` is as before: it waits for files, and never skips what it builds.

## Not in this plan

- **The run doesn't say why such a model is built.** No model's line says so today, whatever the reason.
- A function of a program that uses pqflow as a library, if it asks for the time by itself. pqflow only knows DataFusion's names.
- A table that is built again with the same rows still builds what reads it, as with every other reason.

## Files

| Task | Changed |
|---|---|
| 1 | new: `src/util/clock.rs`, `tests/it/clock.rs`; `src/util.rs`, `src/util/time.rs`, `src/project/dag.rs`, `src/outputs/state.rs`, `src/outputs/state/fingerprint.rs`, `src/engine/runner/prepare.rs`, `src/engine/runner/run_loop.rs`, `tests/it/main.rs`, `dev/affected.map` |
| 2 | `docs/running.md`, `docs/troubleshooting.md`, `docs/architecture.md`, `wiki/How-a-Run-Works.md`, `wiki/FAQ.md`, `CHANGELOG.md` |

## Before you start

```bash
git fetch origin
git switch -c models-with-time origin/main
```

To apply a diff below, save it to a file and run `git apply <file>`. Everything is compiled through `dev/run`. The commits are made only if the person you work for asked for them.

**The diffs below were compiled and tested together before this plan was written, and then taken out again.** `dev/run check`, `test`, `interface` and `upgrade` passed. `dev/run changed` as a whole, with the storage, cluster and database suites, has not run.

---

### Task 1: Build them when the time asks for it

**Files:** those of task 1 in the table above.

- [x] **Step 1: Write the failing tests**

Create `tests/it/clock.rs`:

```rust
use crate::common::TempProject;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::STATE_FILE;
use pqflow::internals::{load_project, Work};

const LATE: &str = "SELECT id, due < now() AS late FROM invoices";
const DAY: &str = "SELECT id FROM invoices WHERE due < current_date";

fn project(models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\ninvoices = \"data/invoices.csv\"\n",
    );
    std::fs::create_dir_all(project.path().join("data")).unwrap();
    project.write(
        "data/invoices.csv",
        "id,due\n1,2020-01-01T00:00:00\n2,2099-01-01T00:00:00\n",
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    project
}

/// The tables a run built, sorted.
async fn built(project: &TempProject) -> Vec<String> {
    let loaded = load_project(project.path()).unwrap();
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    let tables = stats.into_iter().filter(|model| !model.view);
    let mut names: Vec<String> = tables.map(|model| model.name).collect();
    names.sort();
    names
}

fn state(project: &TempProject) -> toml::Table {
    let file = project.path().join("out").join(STATE_FILE);
    std::fs::read_to_string(file).unwrap().parse().unwrap()
}

/// Have the state say that `model` was built on `day`, or on none, as before pqflow kept it.
fn built_on(project: &TempProject, model: &str, day: Option<&str>) {
    let mut state = state(project);
    let entry = state["models"][model].as_table_mut().unwrap();
    assert!(entry.remove("day").is_some(), "{model} has no day");
    if let Some(day) = day {
        entry.insert("day".into(), day.into());
    }
    project.write(
        &format!("out/{STATE_FILE}"),
        &toml::to_string(&state).unwrap(),
    );
}

#[tokio::test]
async fn a_model_that_asks_for_the_time_is_never_up_to_date() {
    let p = project(&[
        ("late", LATE),
        ("reads_late", "SELECT count(*) AS n FROM late"),
        ("plain", "SELECT id FROM invoices"),
        ("loaded", "SELECT id, now() AS loaded_at FROM invoices"),
        ("words", "SELECT id, 'now()' AS word FROM invoices -- now()"),
    ]);
    assert_eq!(built(&p).await.len(), 5);
    assert_eq!(built(&p).await, ["late", "reads_late"]);
}

#[tokio::test]
async fn a_view_asks_for_whoever_reads_it() {
    let view = |sql: &str| format!("-- pqflow: materialized=view\n{sql}");
    let p = project(&[
        ("clock", &view("SELECT id, due, now() AS at FROM invoices")),
        ("behind", &view("SELECT id FROM clock WHERE due < at")),
        ("report", "SELECT count(*) AS n FROM behind"),
        ("plain_view", &view("SELECT id FROM invoices")),
        ("plain", "SELECT id FROM plain_view"),
        // A table is as it was built, whatever wrote it.
        ("loaded", "SELECT id, now() AS loaded_at FROM invoices"),
        ("reads_table", "SELECT loaded_at FROM loaded"),
    ]);
    assert_eq!(built(&p).await.len(), 4);
    assert_eq!(built(&p).await, ["report"]);
}

#[tokio::test]
async fn a_model_that_asks_for_the_day_is_built_once_a_day() {
    let p = project(&[
        ("day", DAY),
        ("reads_day", "SELECT count(*) AS n FROM day"),
        ("plain", "SELECT id FROM invoices"),
    ]);
    built(&p).await;
    assert!(built(&p).await.is_empty());

    for before in [Some("2026-01-01"), None] {
        built_on(&p, "day", before);
        assert_eq!(built(&p).await, ["day", "reads_day"], "{before:?}");
        assert!(built(&p).await.is_empty(), "{before:?}");
    }
}

/// So that a state without such models stays as an older pqflow wrote it.
#[tokio::test]
async fn only_a_model_that_asks_for_the_day_has_one_in_the_state() {
    let p = project(&[("day", DAY), ("late", LATE), ("plain", "SELECT 1 AS id")]);
    built(&p).await;
    let state = state(&p);
    let has_day = |model: &str| state["models"][model].get("day").is_some();
    assert!(has_day("day"));
    assert!(!has_day("late") && !has_day("plain"));
}

/// It looks for new rows on each run. Without any, what reads it is skipped.
#[tokio::test]
async fn an_incremental_model_that_adds_nothing_builds_nothing_else() {
    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=due\n";
    let past = format!("{header}SELECT id, due FROM invoices WHERE due <= now()");
    let p = project(&[("past", &past), ("reads_past", "SELECT id FROM past")]);
    assert_eq!(built(&p).await, ["past", "reads_past"]);
    assert_eq!(built(&p).await, ["past"]);
}
```

And in `tests/it/main.rs`:

```diff
--- a/tests/it/main.rs
+++ b/tests/it/main.rs
@@ -20,6 +20,7 @@ mod cassandra_sources;
 mod catalog;
 mod changed_sql;
 mod checks;
+mod clock;
 mod cluster;
 mod cluster_rules;
 mod column_freshness;
```

- [x] **Step 2: See them fail**

Run: `dev/run test --test it clock::`

Expected: all 5 fail.

- [x] **Step 3: Find the functions in the SQL**

Create `src/util/clock.rs`, with its unit tests:

```rust
//! Whether SQL asks for the time, so that its result can change although nothing it reads does.
//! Found in the parsed SQL, so `now()` in a string or a comment is none.
//!
//! `random()` and `uuid()` give other values each time too, but nobody waits for the next one.

use datafusion::sql::sqlparser::ast::{
    DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem, SetExpr,
    Statement, Value, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use std::ops::ControlFlow;

/// How soon a result can be another one. The later of two is the one that counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Clock {
    /// When the day is another one, in UTC as DataFusion's `current_date`.
    Day,
    /// At any time.
    Moment,
}

/// What a SQL text asks of the clock.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Clocks {
    pub(crate) anywhere: Option<Clock>,
    /// Without the columns that are just `now()`, such as `now() AS loaded_at`. In a table that is
    /// when it was built, which stays true. In a view it is the time of whoever reads it.
    pub(crate) in_a_table: Option<Clock>,
}

pub(crate) fn clocks(sql: &str) -> Result<Clocks, ParserError> {
    let mut statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    let anywhere = asked_for(&statements);
    for statement in &mut statements {
        if let Statement::Query(query) = statement {
            leave_out_build_times(&mut query.body);
        }
    }
    let in_a_table = asked_for(&statements);
    Ok(Clocks {
        anywhere,
        in_a_table,
    })
}

fn asked_for(statements: &Vec<Statement>) -> Option<Clock> {
    let mut found = Found::default();
    let _ = statements.visit(&mut found);
    found.clock
}

#[derive(Default)]
struct Found {
    clock: Option<Clock>,
    /// Inside how many expressions that make a day of `now()`.
    in_day: usize,
}

impl Visitor for Found {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.in_day += usize::from(is_day_of_now(expr));
        let clock = match clock_of(expr) {
            Some(Clock::Moment) if self.in_day > 0 => Some(Clock::Day),
            clock => clock,
        };
        self.clock = self.clock.max(clock);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.in_day -= usize::from(is_day_of_now(expr));
        ControlFlow::Continue(())
    }
}

/// The names of DataFusion's functions, and their other ones.
fn clock_of(expr: &Expr) -> Option<Clock> {
    let Expr::Function(function) = expr else {
        return None;
    };
    match name(function).as_str() {
        "now" | "current_timestamp" | "current_time" => Some(Clock::Moment),
        "current_date" | "today" => Some(Clock::Day),
        _ => None,
    }
}

fn name(function: &Function) -> String {
    function.name.to_string().to_lowercase()
}

fn is_now(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_now(inner),
        _ => clock_of(expr) == Some(Clock::Moment),
    }
}

/// `CAST(now() AS DATE)`, or `date_trunc('month', now())` with a day or more.
fn is_day_of_now(expr: &Expr) -> bool {
    match expr {
        Expr::Cast {
            expr, data_type, ..
        } => *data_type == DataType::Date && is_now(expr),
        Expr::Function(function) if name(function) == "date_trunc" => {
            let FunctionArguments::List(list) = &function.args else {
                return false;
            };
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(unit))), FunctionArg::Unnamed(FunctionArgExpr::Expr(time))] =
                list.args.as_slice()
            else {
                return false;
            };
            let Value::SingleQuotedString(unit) = &unit.value else {
                return false;
            };
            let units = ["day", "week", "month", "quarter", "year"];
            units.contains(&unit.to_lowercase().as_str()) && is_now(time)
        }
        _ => false,
    }
}

/// Put NULL for each column of the outermost SELECT that is just `now()`.
fn leave_out_build_times(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } = item
                {
                    if is_build_time(expr) {
                        *expr = Expr::Value(Value::Null.into());
                    }
                }
            }
        }
        SetExpr::Query(query) => leave_out_build_times(&mut query.body),
        SetExpr::SetOperation { left, right, .. } => {
            leave_out_build_times(left);
            leave_out_build_times(right);
        }
        _ => {}
    }
}

/// `now()`, also cast to another type. A day isn't one: a model of today is another tomorrow.
fn is_build_time(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_build_time(inner),
        Expr::Cast {
            expr, data_type, ..
        } => *data_type != DataType::Date && is_build_time(expr),
        _ => is_now(expr),
    }
}

#[cfg(test)]
mod tests {
    use super::Clock::{Day, Moment};
    use super::*;

    #[test]
    fn finds_the_functions_by_all_their_names() {
        for (condition, expected) in [
            ("due < now()", Some(Moment)),
            ("due < NOW()", Some(Moment)),
            ("due < current_timestamp", Some(Moment)),
            ("due < CURRENT_TIMESTAMP()", Some(Moment)),
            ("at < current_time", Some(Moment)),
            ("day < current_date", Some(Day)),
            ("day < current_date()", Some(Day)),
            ("day < today()", Some(Day)),
            ("day < CAST(now() AS DATE)", Some(Day)),
            ("day < (now())::date - 7", Some(Day)),
            ("day < date_trunc('Month', now())", Some(Day)),
            ("at < date_trunc('hour', now())", Some(Moment)),
            ("day < current_date AND due < now()", Some(Moment)),
            ("CAST(now() AS DATE) = day AND due < now()", Some(Moment)),
            // Another day somewhere else than in UTC.
            (
                "day < CAST(now() AT TIME ZONE 'Asia/Tokyo' AS DATE)",
                Some(Moment),
            ),
            ("id IN (SELECT id FROM u WHERE due < now())", Some(Moment)),
            ("a = 'now()' AND now < today -- now()", None),
            ("random() < 0.5", None),
        ] {
            let sql = format!("SELECT * FROM t WHERE {condition}");
            let found = clocks(&sql).unwrap();
            assert_eq!(found.anywhere, expected, "{condition}");
            assert_eq!(found.in_a_table, expected, "{condition}");
        }
    }

    #[test]
    fn a_column_that_is_just_now_says_when_the_table_was_built() {
        for (sql, in_a_table) in [
            ("SELECT id, now() AS loaded_at FROM t", None),
            ("SELECT now(), CAST((now()) AS TIMESTAMP) AS b FROM t", None),
            (
                "SELECT 1, now() UNION ALL (SELECT 2, current_timestamp)",
                None,
            ),
            (
                "SELECT now() AS a, due < now() AS late FROM t",
                Some(Moment),
            ),
            ("SELECT now() - due AS age FROM t", Some(Moment)),
            ("SELECT CAST(now() AS DATE) AS day FROM t", Some(Day)),
            (
                "SELECT * FROM (SELECT now() AS at FROM t) WHERE due < at",
                Some(Moment),
            ),
            (
                "WITH a AS (SELECT now() AS at FROM t) SELECT at FROM a",
                Some(Moment),
            ),
        ] {
            let found = clocks(sql).unwrap();
            assert!(found.anywhere.is_some(), "{sql}");
            assert_eq!(found.in_a_table, in_a_table, "{sql}");
        }
        let day = clocks("SELECT current_date AS day FROM t").unwrap();
        assert_eq!(day.in_a_table, Some(Day));
    }
}
```

- [x] **Step 4: Ask for them where a run decides what to skip**

The day is the one on which the run began. A run that goes past midnight builds such a model once more the next time, and never once too few.

```diff
--- a/dev/affected.map
+++ b/dev/affected.map
@@ -99,6 +99,7 @@ tests/it/*.rs                                @::
 # Opening sources.
 src/inputs/excel.rs                          excel:: https:: needed_sources:: source_config:: publish_file:: publish_http::
 src/inputs/arrow_source.rs                   remote_arrow:: formats:: https:: compressed_sources:: publish_file:: storage
+src/util/clock.rs                            tests upgrade
 src/util/filters.rs                          tests databases odbc adbc features
 src/util/json_columns.rs                     formats:: source_columns:: https:: compressed_sources:: http_api:: storage
 src/inputs/json_source.rs                    formats:: source_columns:: https:: compressed_sources:: storage
--- a/src/engine/runner/prepare.rs
+++ b/src/engine/runner/prepare.rs
@@ -19,9 +19,11 @@ use crate::outputs::executed_plans::Plans;
 use crate::outputs::output::{register_view, Output};
 use crate::outputs::snapshot;
 use crate::outputs::state::Inputs;
-use crate::project::dag::{reads, Model};
+use crate::project::dag::{clock, reads, Model};
 use crate::project::settings::Materialization;
+use crate::util::clock::Clock;
 use crate::util::errors::{kind_of, ErrorKind};
+use crate::util::time::date;
 use anyhow::{anyhow, Result};
 use std::collections::{BTreeMap, BTreeSet};
 
@@ -259,10 +261,22 @@ impl<'a> Run<'a> {
         Ok(self.options.skip_up_to_date
             && !restart
             && !self.reads_any(model, &self.rebuilt)
+            && self.is_of_now(model)
             && self.commits.state().is_up_to_date(model, inputs)
             && output.is_built(&self.ctx).await?)
     }
 
+    /// Whether the time since the last build can't have changed the output.
+    fn is_of_now(&self, model: &Model) -> bool {
+        match clock(self.work.dag(), model) {
+            None => true,
+            Some(Clock::Day) => {
+                self.commits.state().built_on(&model.name) == Some(date(self.now).as_str())
+            }
+            Some(Clock::Moment) => false,
+        }
+    }
+
     fn skip(&mut self, model: &'a Model) {
         self.options.events.send(Event::UpToDate {
             model: model.name.clone(),
--- a/src/engine/runner/run_loop.rs
+++ b/src/engine/runner/run_loop.rs
@@ -37,11 +37,13 @@ use crate::outputs::output::{register_view, Output};
 use crate::outputs::remote_output::{stop_at, Commits, Stop};
 use crate::outputs::snapshot;
 use crate::outputs::state::{Measured, StateFile};
-use crate::project::dag::{reads, Model};
+use crate::project::dag::{clock, reads, Model};
 use crate::project::output_paths::output_root;
 use crate::project::session::sharing_context;
 use crate::storage::location::Location;
+use crate::util::clock::Clock;
 use crate::util::errors::{ErrorKind, ResultExt};
+use crate::util::time::date;
 use anyhow::{anyhow, Context, Result};
 use datafusion::prelude::*;
 use futures::future::BoxFuture;
@@ -413,6 +415,10 @@ impl<'a> Run<'a> {
         let model = starting.model;
         let mut state = self.commits.state();
         state.record(model, starting.inputs.clone(), built.refreshed.clone());
+        if clock(self.work.dag(), model) == Some(Clock::Day) {
+            // The day the run began: one that goes past midnight builds the model once more.
+            state.record_day(&model.name, date(self.now));
+        }
         let has_old_rows = built.keeps_rows && state.sql_changed(model);
         // Recorded here, so a change is warned about once.
         state.record_sql(model);
--- a/src/outputs/state.rs
+++ b/src/outputs/state.rs
@@ -26,6 +26,9 @@ struct Entry {
     /// refresh. Empty for every other model.
     #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
     refreshed: BTreeMap<String, i64>,
+    /// The day it was built on, in UTC, for a model that is another one on the next.
+    #[serde(default, skip_serializing_if = "Option::is_none")]
+    day: Option<String>,
     /// Where version 0.2 had what `State::vars` has now.
     #[serde(default, skip_serializing)]
     vars: BTreeMap<String, String>,
@@ -160,11 +163,23 @@ impl State {
             fingerprint: fingerprint(model),
             inputs,
             refreshed,
+            day: None,
             vars: BTreeMap::new(),
         };
         self.models.insert(model.name.clone(), entry);
     }
 
+    /// Remember the day that `model` was built on, if it has an entry.
+    pub(crate) fn record_day(&mut self, name: &str, day: String) {
+        if let Some(entry) = self.models.get_mut(name) {
+            entry.day = Some(day);
+        }
+    }
+
+    pub(crate) fn built_on(&self, name: &str) -> Option<&str> {
+        self.models.get(name)?.day.as_deref()
+    }
+
     /// Forget a model, so it is rebuilt next time.
     pub fn forget(&mut self, name: &str) {
         self.models.remove(name);
@@ -301,6 +316,7 @@ mod tests {
                 fingerprint: fingerprint(&m),
                 inputs: remote.clone(),
                 refreshed: Map::new(),
+                day: None,
                 vars: Map::new(),
             },
         );
--- a/src/outputs/state/fingerprint.rs
+++ b/src/outputs/state/fingerprint.rs
@@ -39,6 +39,7 @@ pub(super) fn fingerprint(model: &Model) -> String {
         // They follow from the SQL. What the tables hold is compared by `Inputs`.
         deps: _,
         sources: _,
+        clocks: _,
         // This model's part of `needed_vars`.
         variables: _,
         vars: _,
--- a/src/project/dag.rs
+++ b/src/project/dag.rs
@@ -12,6 +12,7 @@ use crate::project::settings::{
     merge, parse_header, partition_by, refresh_tiers, sort_by, tags, unique_key, Deletes,
     Materialization, ParquetWrite, Tier,
 };
+use crate::util::clock::{clocks, Clock, Clocks};
 use crate::util::sql::placeholders;
 use anyhow::{anyhow, bail, Context, Result};
 use datafusion::common::TableReference;
@@ -74,6 +75,8 @@ pub struct Model {
     pub needed_vars: Values,
     /// Whether numbers with a point are read as `exact_decimals` says.
     pub exact_decimals: bool,
+    /// What its own SQL asks of the clock; `clock` adds that of the views it reads.
+    pub(crate) clocks: Clocks,
     /// Settings from the model's `-- pqflow:` header, kept so config
     /// settings can be merged in later.
     pub(crate) header: ModelSettings,
@@ -215,6 +218,7 @@ impl Dag {
                 vars: Values::new(),
                 needed_vars: Values::new(),
                 exact_decimals: false,
+                clocks: clocks(text)?,
                 header: header.clone(),
             }
             .resolve(&ModelSettings::default())?;
@@ -471,6 +475,15 @@ pub(crate) fn reads<'a>(dag: &'a Dag, model: &'a Model) -> Reads<'a> {
     Reads { sources, tables }
 }
 
+/// How soon the output of `model` is another one although nothing it reads has changed.
+pub(crate) fn clock(dag: &Dag, model: &Model) -> Option<Clock> {
+    let read = model.deps.iter().cloned().collect();
+    let views = models_read(dag, &read).into_iter();
+    let views = views.filter(|m| !m.has_output());
+    let asked = views.map(|view| view.clocks.anywhere);
+    asked.fold(model.clocks.in_a_table, Option::max)
+}
+
 /// The models that reading `tables` reads, in run order: those named and, for a view,
 /// what is behind it.
 pub(crate) fn models_read<'a>(dag: &'a Dag, tables: &BTreeSet<String>) -> Vec<&'a Model> {
--- a/src/util.rs
+++ b/src/util.rs
@@ -1,6 +1,7 @@
 //! Helpers that know nothing of pqflow's config, models or files: SQL text, column types,
 //! numbers as they are printed. The lowest layer (see `tests/it/layers.rs`).
 
+pub(crate) mod clock;
 pub(crate) mod column_types;
 pub(crate) mod connection_text;
 pub mod errors;
--- a/src/util/time.rs
+++ b/src/util/time.rs
@@ -21,6 +21,12 @@ fn to_the_second(time: SystemTime) -> String {
     format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}")
 }
 
+/// `YYYY-MM-DD` for seconds since the epoch.
+pub(crate) fn date(secs: i64) -> String {
+    let (year, month, day, ..) = utc_parts(secs);
+    format!("{year:04}-{month:02}-{day:02}")
+}
+
 /// `(year, month, day, hour, minute, second)` in UTC for seconds since the epoch.
 pub(crate) fn utc_parts(secs: i64) -> (i64, i64, i64, i64, i64, i64) {
     let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
```

- [x] **Step 5: Run the tests again**

Run: `dev/run test --test it clock::`, then `dev/run test --lib clock`

Expected: 5 and 2 pass.

- [x] **Step 6: Make sure that the tests notice mistakes**

Try each, see the named test fail, and take it back. All were tried once:

| Mistake | Test that fails |
|---|---|
| `clock` leaves out the views | `a_view_asks_for_whoever_reads_it` |
| `clock` takes `in_a_table` for a view | `a_view_asks_for_whoever_reads_it` |
| `clock` takes `anywhere` for the model itself | `a_model_that_asks_for_the_time_is_never_up_to_date` |
| the day isn't recorded, or any recorded day is good enough | `a_model_that_asks_for_the_day_is_built_once_a_day` |
| the day is recorded for all that ask for the time | `only_a_model_that_asks_for_the_day_has_one_in_the_state` |

- [x] **Step 7: Check and commit**

Run: `dev/run check`, then `dev/run test`

Expected: everything passes, also the pinned fingerprints.

```bash
git add src tests dev
git commit -m "fix: build a model again when the time changes its result"
```

---

### Task 2: Documentation

**Files:** those of task 2 in the table above.

- [x] **Step 1: Change the pages**

````diff
--- a/CHANGELOG.md
+++ b/CHANGELOG.md
@@ -9,9 +9,10 @@ the page that describes it. The headings, in this order, are **Breaking**, **Dep
 
 ## Next
 
-No model is built again after the upgrade, except once those with a source folder that also has files that aren't read
-(the second entry under "Fixed"). To go back to 0.4.1, first move all models and SQL tests out of their subfolders and
-remove `tags`: 0.4.1 refuses both. It ignores `exact_decimals` without a warning, so cast the numbers first. The outputs can stay.
+No model is built again after the upgrade, except once those with a source folder that also has files that aren't read, and
+those that use the time (the third and the first entry under "Fixed"). To go back to 0.4.1, first move all models and SQL
+tests out of their subfolders and remove `tags`: 0.4.1 refuses both. It ignores `exact_decimals` without a warning, so cast
+the numbers first. The outputs can stay.
 
 ### Added
 - Models and SQL tests can be in subfolders of `models/` and `data_tests/`. The folder isn't part of the name, so moving a
@@ -30,6 +31,11 @@ remove `tags`: 0.4.1 refuses both. It ignores `exact_decimals` without a warning
   ([Folders](docs/models.md#folders))
 
 ### Fixed
+- A model that uses `now()` or `current_date` was skipped while its sources stayed the same, so an invoice that became
+  overdue overnight was missing. Now one with `now()` is built on **every run**, with what reads it, and one with
+  `current_date` on the first run of each day. A column that is just `now()`, such as `now() AS loaded_at`, builds nothing
+  again in the outermost `SELECT` of a table, but does in a view or a `WITH`: move it out if such a model needn't be built
+  each time ([Models that ask for the time](docs/running.md#models-that-ask-for-the-time))
 - A source that is a folder left out the files in its subfolders without a word, except where the columns of CSV files
   differed. Now it reads them, in every format. **This can add rows.** A model that is up to date gets them when its source
   changes; to have them at once, run `pqflow run --full`. An incremental model needs `--full-refresh`, which drops rows that
--- a/docs/architecture.md
+++ b/docs/architecture.md
@@ -45,7 +45,7 @@ between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/lay
 `lib.rs` has the public names, which `main.rs` uses alone, and `internals`, which only `tests/` may use.
 
 `util/` — knows nothing of configs, models or files:
-- `sql.rs` — quoting and placeholders; `filters.rs` — the filters of a query as conditions that a server can run; `connection_text.rs` — passwords written in a connection, and errors without a login; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared, as written and as a project names them; `units.rs` — counts, sizes and times as printed; `errors.rs` — the kind of an error (`ErrorKind`), which every layer can attach, and `ConnectionLost`, after which a model is built again; `time.rs` — times as text; `file_copy.rs` — writing a DataFrame to files with DataFusion's `COPY`, in the order of its last `ORDER BY`; `files.rs` — times and sizes of local files, and the `.sql` files at any depth in a folder; `json_columns.rs` — the columns of JSON rows in one order; `requests.rs` — asking for several things at once and taking the answers in order
+- `sql.rs` — quoting and placeholders; `filters.rs` — the filters of a query as conditions that a server can run; `connection_text.rs` — passwords written in a connection, and errors without a login; `expand.rs` — `${NAME}` in config values; `column_types.rs` — types as compared, as written and as a project names them; `units.rs` — counts, sizes and times as printed; `errors.rs` — the kind of an error (`ErrorKind`), which every layer can attach, and `ConnectionLost`, after which a model is built again; `time.rs` — times as text; `clock.rs` — whether SQL asks for the time; `file_copy.rs` — writing a DataFrame to files with DataFusion's `COPY`, in the order of its last `ORDER BY`; `files.rs` — times and sizes of local files, and the `.sql` files at any depth in a folder; `json_columns.rs` — the columns of JSON rows in one order; `requests.rs` — asking for several things at once and taking the answers in order
 
 `events/` — what a command reports while it works:
 - `event.rs` — `Event`, and `Events`, where it is sent; `outcomes.rs` — results of models and tests; `report.rs` — the line `pqflow` prints for each event; `json.rs` — the line `--events` writes
--- a/docs/running.md
+++ b/docs/running.md
@@ -4,6 +4,7 @@ What `pqflow run` builds, in what order, with how much memory, and what it repor
 
 - [Run part of the graph](#run-part-of-the-graph)
 - [Skipping up-to-date models](#skipping-up-to-date-models)
+- [Models that ask for the time](#models-that-ask-for-the-time)
 - [Parallel runs](#parallel-runs)
 - [Memory limits](#memory-limits)
 - [Large models on a cluster](#large-models-on-a-cluster)
@@ -68,7 +69,8 @@ A view is never skipped: it is planned on every run, and the models that read it
 skipped or rebuilt by what is under it. A `refresh` model is never skipped either: its
 partitions come due as time passes. A model downstream of an incremental model is skipped
 when a run of that model changed nothing, and rebuilt when it added rows or changed a
-partition. A `unique_key` model rewrites its whole output, so its readers are always rebuilt
+partition. A model that [asks for the time](#models-that-ask-for-the-time) isn't skipped either, or only on the same day.
+A `unique_key` model rewrites its whole output, so its readers are always rebuilt
 after it runs. The file also keeps, for each `refresh` model, when
 each of its partitions was last refreshed (a `refreshed` table of date to unix seconds), and a
 hash of the SQL each model was last built with, for the
@@ -111,6 +113,25 @@ Good to know:
   `--full` after that.
 - `--full` is separate from `--full-refresh`, which only restarts incremental models.
 
+## Models that ask for the time
+A model such as `SELECT id, due < now() AS late FROM invoices` has another result later, although no file has changed. So
+the functions that ask for the time decide too whether a model is skipped:
+
+| In the model's SQL, or in a view that it reads | The model is built |
+|---|---|
+| `now()`, `current_timestamp`, `current_time` | on every run |
+| `current_date`, `today()`, `CAST(now() AS DATE)`, `date_trunc('month', now())` (also `day`, `week`, `quarter`, `year`) | on the first run of each day |
+| a column that is just `now()`, as in `SELECT *, now() AS loaded_at FROM orders` | as any other: it says when the table was built, which stays true |
+
+- A table that is built again also builds the models that read it, and is [published](outputs.md) again. If a day is exact
+  enough, ask for `current_date` and not for `now()`.
+- `now() AS loaded_at` counts as such a column only in the outermost `SELECT` of a table. In a `WITH`, a subquery or a view,
+  the rest of the SQL can compare it, so the model is built on every run. Move it to the outermost `SELECT`.
+- The day changes at midnight UTC, as `current_date` does.
+- An incremental model looks for new rows on such a run. If it adds none, what reads it is skipped.
+- `random()` and `uuid()` don't count. Nor does a time in `delete_when`, which is only compared with new rows.
+- `run --watch` waits for files, not for the time.
+
 ## Parallel runs
 A model starts as soon as the models it reads are done, and up to `--jobs` run at the same
 time (`-j`, default one per CPU). A test and a publish count as one each. Their lines can
--- a/docs/troubleshooting.md
+++ b/docs/troubleshooting.md
@@ -112,7 +112,8 @@ expires two minutes later, and the next command takes it over. There is nothing
 or the server can't do them. It then can't have the lock: remove `remote_lock` and keep runs apart with the scheduler.
 
 **A model says `up to date` but you expected a rebuild.** Only file times and sizes are
-compared. Run `pqflow run --full`, or `--select` the model with `--full`.
+compared, and whether the SQL [asks for the time](running.md#models-that-ask-for-the-time). Run `pqflow run --full`, or
+`--select` the model with `--full`.
 
 **``model 'x' has not been built; run `pqflow run` first``** (from `pqflow compact`). There
 is nothing to compact yet. Build the model first.
--- a/wiki/FAQ.md
+++ b/wiki/FAQ.md
@@ -8,11 +8,11 @@ One machine does the work, and sorts and aggregates [spill to disk](https://gith
 
 ### Why was my model skipped?
 
-Its SQL, settings and inputs are the same as in the last run, going by file times and sizes. `pqflow run --full` runs it regardless. [[How a Run Works]] has the exact rule.
+Its SQL, settings and inputs are the same as in the last run, going by file times and sizes, and it doesn't ask for the time with `now()`. `pqflow run --full` runs it regardless. [[How a Run Works]] has the exact rule.
 
 ### Why is my model never skipped?
 
-It reads something pqflow can't check from outside (a database, a Google Sheet, a web API, an `https://` file), it uses `refresh`, or it is a view.
+It reads something pqflow can't check from outside (a database, a Google Sheet, a web API, an `https://` file), it uses `refresh`, it asks for the time with `now()`, or it is a view.
 
 ### My incremental model has the same row twice. Why?
 
--- a/wiki/How-a-Run-Works.md
+++ b/wiki/How-a-Run-Works.md
@@ -43,7 +43,7 @@ A model is up to date when its fingerprint matches the run state, its source fil
 
 Of a source that is a folder, only the files that it reads count, so a `.DS_Store` or a marker file builds nothing again. Files are compared by **modification time and size**, plus the ETag in object storage. Contents aren't read. That makes the check quick, and it is why a file changed without a new time or size goes unnoticed. `--full` is the way around it. The state keeps one hash per source or model read, not the list of files, so a source of thousands of files doesn't make it large.
 
-Some models can't be judged from outside, so they are never skipped: those that read a database, a Google Sheet, a web API or an `https://` file, and `refresh` models, whose partitions come due with time.
+Some models can't be judged from outside, so they are never skipped: those that read a database, a Google Sheet, a web API or an `https://` file, and `refresh` models, whose partitions come due with time. A model that uses `now()` is built on every run and one that uses `current_date` once a day: see [Models that ask for the time](https://github.com/nandanthakur/pqflow/blob/main/docs/running.md#models-that-ask-for-the-time).
 
 Inputs are measured **before** a model is built. A file that changes while the model runs therefore looks changed next time, and the model is built again. Each is measured once in a run, before the first model that reads it, so a source that ten models read is listed once.
 
````

- [x] **Step 2: Check everything**

Run: `dev/run changed`, then `dev/run interface`

Expected: both end without a failure. The upgrade suite is in it, and shows that no other model is built again.

- [x] **Step 3: Commit**

```bash
git add docs/*.md wiki CHANGELOG.md
git commit -m "docs: say which models the time builds again"
```

---

## After the merge, in pqflow-testbed

Put an image with this into `pqflow-version` and run `./testbed gaps`: D09 should become `native`. That is work of its own.
