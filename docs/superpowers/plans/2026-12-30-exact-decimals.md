# Exact Decimals Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `amount * 1.19` can be exact: the documentation says how to cast the number, and a new setting `exact_decimals = true` does it for a whole project ([334](https://github.com/nandanthakur/pqflow/issues/334)).

**Architecture:** DataFusion asks a list of `ExprPlanner`s about each calculation while it reads SQL. pqflow adds one of its own, which makes a written number a `DECIMAL` if the other side is one. It is added to every session that reads the project's SQL, and the setting is part of each model's fingerprint.

**Tech Stack:** Rust, DataFusion 56.0.0, Ballista 56.0.0. No new dependency.

---

**Done** on 2026-12-30, as written. `dev/run changed` has run as a whole since, and passed.

## What happens today

`CAST(2.50 AS DECIMAL(10, 2)) * 1.19` is the `DOUBLE` 2.9749999999999996, which is rounded to 2.97 instead of 2.98. Of the 100,000 amounts from 0.01 to 1,000.00, 251 get another cent with `* 1.19` and 648 with `* 1.075`. Whole numbers are right already: `amount * 2` and `amount / 3` are `DECIMAL`.

## Why not DataFusion's own setting

The issue proposes `parse_float_as_decimal`. It was tried on about 110 expressions. It corrects the cents, but it makes *every* number with a point a `DECIMAL`, also beside a `DOUBLE`, and that breaks queries that work:

| SQL, with `v` a `DOUBLE` | DataFusion's setting | This plan |
|---|---|---|
| `amount * 1.19` | exact | exact |
| `WHERE v > 1.5`, `coalesce(v, 0.0)` | **the query fails** if one `v` is NaN, infinite or 10^15 and more | as today |
| `coalesce(v, 0.0)`, `CASE ... ELSE 0.0` | the column becomes `DECIMAL(30, 15)`, and 1e-20 becomes 0 | as today |
| `1.0 * 2 / 3` | 0.66666 | as today |
| `1.0 * 1 / 1000000` | 0.00000 | as today |
| pqflow's own tests, with it on for all | 2 of 1,364 fail | all pass |

So the plan has a narrower rule, and a name of its own for it.

## The rule

With `exact_decimals = true`, a number with a point is a `DECIMAL` where it is calculated (`+ - * / %`) with a `DECIMAL`. That is what a whole number is there today.

- `amount * (1 + 0.19)` and `amount * CASE ... THEN 1.19 ELSE 1.07 END` count too, as only written numbers are in them.
- Everything else stays a `DOUBLE`: beside a `DOUBLE` or a whole number, in comparisons and in functions.
- **A division of numbers stays as well**: `amount * (1 / 3.0)` would be `amount * 0.3333`.
- `amount * CAST(1.19 AS DOUBLE)` is the way to keep a `DOUBLE`.

Not covered, and said in the documentation: a rate from a column or from `[vars]`. DataFusion puts a variable's value in after it has decided the types. `CAST($rate AS DECIMAL(4, 2))` is exact with and without the setting.

## What changes for users

- **Nothing without the setting.** No model is built again by the upgrade; the pinned hashes stay.
- **Turning it on or off builds every table once**, also those without such a number. Finding out which ones have one would need the views behind them as well, for a thing one does once.
- **An incremental model fails if a column's type changes**, with today's message: `column 'x' changed type from Float64 to Decimal128(14, 4); run pqflow run --full-refresh`. If the type stays, because the model casts the result, it appends, and older rows keep their cents.
- **A result with more than 38 digits fails** with `Arithmetic overflow`, where a `DOUBLE` lost digits silently. This concerns a Postgres `numeric` without a precision, `DECIMAL(38, 20)`: `* 1.19` leaves 16 digits before the point. DataFusion notices it only above 1.7 × 10^38, the limit of 128 bits, so a result just above 38 digits passes. That is so for every product of two `DECIMAL`s today.
- **Dividing by `0.0` fails**, as dividing by `0` does today. As a `DOUBLE` it was infinite.
- pqflow 0.4.1 ignores the setting without a warning. The changelog says so.

## Not in this plan

- **On for everyone.** It would change the types of outputs, so it needs the path in `docs/compatibility.md`. The setting has to be in use first.
- A setting per model: a view's SQL is planned inside the model that reads it, so the two could disagree.

## Files

| Task | Changed |
|---|---|
| 1 | `docs/models.md`, `docs/troubleshooting.md` |
| 2 | new: `src/project/exact_decimals.rs`, `tests/it/exact_decimals.rs`; `src/project.rs`, `src/project/config.rs`, `src/project/session.rs`, `src/project/dag.rs`, `src/inputs/sources.rs`, `src/describe/catalog.rs`, `src/engine/load.rs`, `src/engine/unit_tests.rs`, `src/outputs/state/fingerprint.rs`; `docs/`, `wiki/Coming-from-dbt.md`, `CHANGELOG.md`, `dev/affected.map`, `dev/docs.map` |
| 3 | `src/engine/cluster/remote.rs`, `tests/it/cluster.rs` |

## Before you start

```bash
git fetch origin
git switch -c exact-decimals origin/main
```

To apply a diff below, save it to a file and run `git apply <file>`. Everything is compiled through `dev/run`. The commits are made only if the person you work for asked for them.

**The diffs below were compiled and tested together before this plan was written, and then taken out again. `dev/run check`, `test`, `interface`, `upgrade` and `cluster-1` passed. `dev/run changed` as a whole, with the storage and database suites, has not run.**

---

### Task 1: Say how to calculate exactly today

It helps everybody at once, also those who never turn the setting on.

**Files:**
- Modify: `docs/models.md`, `docs/troubleshooting.md`

- [x] **Step 1: Write the section**

````diff
--- a/docs/models.md
+++ b/docs/models.md
@@ -17,6 +17,7 @@
 - [Tiered refresh: `refresh`](#tiered-refresh-refresh)
 - [Views](#views)
 - [Variables](#variables)
+- [Exact amounts](#exact-amounts)
 
 ## Names
 A model has the name of its file, and SQL reads it by that name: `FROM Top` reads `models/Top.sql`. Without quotes,
@@ -480,3 +481,15 @@
   `pqflow.toml`.
 - **Compile.** `compile` prints each plan with the values bound; `--substrait` writes
   the bound plan.
+
+## Exact amounts
+A number with a point in SQL, such as `1.19`, is a `DOUBLE`, and a `DECIMAL` calculated with a `DOUBLE` is one too. A
+`DOUBLE` can't hold most amounts exactly, so some get another cent when they are rounded:
+
+```sql
+SELECT CAST(2.50 AS DECIMAL(10, 2)) * 1.19                         -- 2.9749999999999996, rounded 2.97
+SELECT CAST(2.50 AS DECIMAL(10, 2)) * CAST(1.19 AS DECIMAL(4, 2))  -- 2.9750, rounded 2.98
+```
+
+So cast each number that an amount is calculated with. A whole number needs no cast: `amount * 2` and `amount / 3` are
+`DECIMAL` already. A [variable](#variables) with a point is a `DOUBLE` as well: write `CAST($rate AS DECIMAL(4, 2))`.
--- a/docs/troubleshooting.md
+++ b/docs/troubleshooting.md
@@ -93,6 +93,9 @@
 **Revenue prints float noise like `1234.5699999`.** Your `data/` was generated by an older
 pqflow that wrote `amount` as a float. Run `pqflow gen-data` again.
 
+**An amount is one cent off, or prints like `2.9749999999999996`.** It was multiplied with a number such as `1.19`,
+which is a `DOUBLE`. Cast the number: `amount * CAST(1.19 AS DECIMAL(4, 2))` ([Exact amounts](models.md#exact-amounts)).
+
 **`source 'orders' (...) overlaps output_dir (...)`.** `output_dir` or a model's output
 would land on (or inside) a source, so pqflow refused to start and wrote nothing. Point
 `output_dir` somewhere else, or move the source.
````

- [x] **Step 2: Check the links**

Run: `dev/run test --test it doc`

Expected: all pass.

- [x] **Step 3: Commit**

```bash
git add docs
git commit -m "docs: say how to calculate amounts exactly"
```

---

### Task 2: The setting `exact_decimals`

**Files:** those of task 2 in the table above.

- [x] **Step 1: Write the failing tests**

Create `tests/it/exact_decimals.rs`:

```rust
use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, unit_tests, vars, Work};
use serde_json::Value;

const ON: &str = "exact_decimals = true\n";

/// A project without sources: the models write their own rows.
fn project(setting: &str, models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    configure(&project, setting, "");
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    project
}

fn configure(project: &TempProject, setting: &str, tables: &str) {
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n{setting}[sources]\n[vars]\nrate = 1.19\n{tables}"),
    );
}

/// The first row of `SELECT <values> FROM one`, as text. `one` has the DECIMAL `d`, the DOUBLE `v`
/// and the whole number `n`.
async fn row(project: &TempProject, values: &[&str]) -> anyhow::Result<Vec<String>> {
    let loaded = load_project(project.path())?;
    let ctx = runner::context_with_models(&Work::on(&loaded)).await?;
    let values = values.iter().enumerate();
    let columns: Vec<String> = values.map(|(i, v)| format!("{v} AS c{i}")).collect();
    let sql = format!(
        "WITH one AS (SELECT CAST(2.50 AS DECIMAL(10, 2)) AS d, CAST(3 AS DOUBLE) AS v, \
         CAST(3 AS BIGINT) AS n) SELECT {} FROM one",
        columns.join(", ")
    );
    let batches = vars::plan_query(&ctx, &sql, loaded.vars())
        .await?
        .collect()
        .await?;
    let batch = batches.iter().find(|batch| batch.num_rows() > 0).unwrap();
    let columns = batch.columns().iter();
    Ok(columns
        .map(|column| array_value_to_string(column, 0))
        .collect::<Result<_, _>>()?)
}

/// The tables a run built.
async fn built(project: &TempProject) -> anyhow::Result<Vec<String>> {
    let loaded = load_project(project.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(&Work::on(&loaded), &options).await?;
    let tables = stats.into_iter().filter(|model| !model.view);
    Ok(tables.map(|model| model.name).collect())
}

#[tokio::test]
async fn a_decimal_times_a_written_number_is_exact() {
    let (off, on) = (project("", &[]), project(ON, &[]));
    for (calculation, before, exact) in [
        ("d * 1.19", "2.9749999999999996", "2.9750"),
        ("1.19 * d", "2.9749999999999996", "2.9750"),
        ("d * -1.19", "-2.9749999999999996", "-2.9750"),
        ("d * (1 + 0.19)", "2.9749999999999996", "2.9750"),
        ("d * n * 1.19", "8.924999999999999", "8.9250"),
        ("n * 1.19 * d", "8.924999999999999", "8.9250"),
        ("sum(d) OVER () * 1.19", "2.9749999999999996", "2.9750"),
        (
            "d * CASE n WHEN 3 THEN 1.19 ELSE 1.07 END",
            "2.9749999999999996",
            "2.9750",
        ),
        ("d % 0.7", "0.40000000000000013", "0.40"),
        ("d + 0.005", "2.505", "2.505"),
        ("d / 1.19", "2.100840336134454", "2.100840"),
    ] {
        let of = async |project| row(project, &[calculation]).await.unwrap()[0].clone();
        assert_eq!(of(&off).await, before, "{calculation} without the setting");
        assert_eq!(of(&on).await, exact, "{calculation}");
    }
}

/// The amounts of the issue: every cent from 0.01 to 1,000.00.
#[tokio::test]
async fn no_amount_gets_another_cent() {
    let wrong = |rate: &str, thousandths: u32| {
        format!(
            "(SELECT count(*) FROM (SELECT value AS cents, \
             CAST(CAST(value AS DECIMAL(10, 2)) / 100 AS DECIMAL(10, 2)) AS amount \
             FROM generate_series(1, 100000)) \
             WHERE CAST(round(amount * {rate}, 2) AS DECIMAL(12, 2)) * 100 \
             <> (cents * {thousandths} + 500) / 1000)"
        )
    };
    let counts = [wrong("1.19", 1190), wrong("1.075", 1075)];
    let counts = [counts[0].as_str(), counts[1].as_str()];
    let off = row(&project("", &[]), &counts).await.unwrap();
    let on = row(&project(ON, &[]), &counts).await.unwrap();
    assert!(off.iter().all(|count| count != "0"), "{off:?}");
    assert_eq!(on, ["0", "0"]);
}

/// What DataFusion's own setting changes too, and why this isn't that one.
#[tokio::test]
async fn a_number_beside_anything_else_stays_a_double() {
    let (off, on) = (project("", &[]), project(ON, &[]));
    let values = [
        "1.0 * 2 / 3",
        "1 / 3.0 * 3",
        "0.1 + 0.2",
        "n * 1.19",
        "1e300",
        "v * 0.1",
        "v / 0.3",
        "sum(v * 0.1) OVER ()",
        "coalesce(v, 0.0)",
        "greatest(v, 0.0)",
        "CASE WHEN v > 1.5 THEN v ELSE 0.0 END",
        "arrow_typeof(coalesce(v, 0.0))",
        "arrow_typeof(1.19)",
        "arrow_typeof(n * 1.19)",
        "CAST('NaN' AS DOUBLE) > 1.5",
        "CAST('1e20' AS DOUBLE) BETWEEN 1.5 AND 3.5",
        "CAST('inf' AS DOUBLE) IN (1.5, 2.5)",
        "nullif(CAST('1e20' AS DOUBLE), 0.0)",
        "d > 1.19",
        "d = 2.5",
        // The ways to keep a DOUBLE.
        "d * CAST(1.19 AS DOUBLE)",
        "CAST(d AS DOUBLE) * 1.19",
        "d * v",
        // As a DECIMAL, 1 / 3.0 is 0.3333, and 1e300 has too many digits.
        "d * (1 / 3.0)",
        "d * 1e300",
    ];
    let before = row(&off, &values).await.unwrap();
    assert_eq!(row(&on, &values).await.unwrap(), before);
}

#[tokio::test]
async fn a_variable_stays_a_double_unless_it_is_cast() {
    let on = project(ON, &[]);
    let both = ["d * $rate", "d * CAST($rate AS DECIMAL(4, 2))"];
    let values = row(&on, &both).await.unwrap();
    assert_eq!(values, ["2.9749999999999996", "2.9750"]);
}

#[tokio::test]
async fn a_result_with_too_many_digits_fails() {
    let on = project(ON, &[]);
    // 38 digits, 22 of them after the point.
    let of = |amount: &str| format!("CAST('{amount}' AS DECIMAL(38, 20)) * 1.19");
    let fits = row(&on, &[&of("8000000000000000")]).await.unwrap();
    assert_eq!(fits, ["9520000000000000.0000000000000000000000"]);
    for (calculation, expected) in [
        (of("20000000000000000"), "Overflow"),
        (
            "CAST(5000 AS DECIMAL(38, 20)) * 0.3333333333333333".to_string(),
            "Overflow",
        ),
        (
            "CAST(5 AS DECIMAL(38, 20)) * 0.0003333333333333333".to_string(),
            "would exceed max scale",
        ),
        ("d / 0.0".to_string(), "Divide by zero"),
    ] {
        let e = format!("{:#}", row(&on, &[&calculation]).await.unwrap_err());
        assert!(e.contains(expected), "{calculation}: {e}");
    }
}

const GROSS: &str = "SELECT CAST(2.50 AS DECIMAL(10, 2)) * 1.19 AS gross";

#[tokio::test]
async fn turning_it_on_or_off_builds_the_tables_once() {
    let view = format!("-- pqflow: materialized=view\n{GROSS}");
    let models = [
        ("bill", GROSS),
        ("rates", view.as_str()),
        ("report", "SELECT gross FROM rates"),
    ];
    let p = project("", &models);
    let both = ["bill", "report"];
    assert_eq!(built(&p).await.unwrap(), both);
    let gross = ["(SELECT gross FROM bill)", "(SELECT gross FROM report)"];
    let inexact = ["2.9749999999999996", "2.9749999999999996"];
    assert_eq!(row(&p, &gross).await.unwrap(), inexact);

    configure(&p, ON, "");
    assert_eq!(built(&p).await.unwrap(), both);
    assert_eq!(row(&p, &gross).await.unwrap(), ["2.9750", "2.9750"]);
    assert!(built(&p).await.unwrap().is_empty());

    configure(&p, "exact_decimals = false\n", "");
    assert_eq!(built(&p).await.unwrap(), both);
    assert_eq!(row(&p, &gross).await.unwrap(), inexact);
    configure(&p, "", "");
    assert!(built(&p).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_incremental_model_asks_for_a_full_refresh() {
    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
    let model = format!("{header}{GROSS}, TIMESTAMP '2026-01-01' AS ts");
    let p = project("", &[("bill", &model)]);
    built(&p).await.unwrap();

    configure(&p, ON, "");
    let e = format!("{:#}", built(&p).await.unwrap_err());
    assert!(e.contains("'gross' changed type from Float64"), "{e}");
    assert!(e.contains("--full-refresh"), "{e}");
}

/// Both plan the models in a session of their own.
#[tokio::test]
async fn unit_tests_and_the_catalog_calculate_as_a_run_does() {
    let p = project(ON, &[("bill", GROSS)]);
    let test = "[unit_tests.exact]\nmodel = \"bill\"\nexpect = [{ gross = \"2.9750\" }]\n";
    configure(&p, ON, test);
    let loaded = load_project(p.path()).unwrap();
    let outcomes = unit_tests::run(&loaded).await.unwrap();
    assert_eq!(outcomes[0].failure, None);

    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    let catalog: Value = serde_json::from_str(&json).unwrap();
    let gross = &catalog["models"][0]["columns"][0];
    assert_eq!(gross["type"], "Decimal128(14, 4)", "{gross}");
}
```

And in `tests/it/main.rs`:

```diff
--- a/tests/it/main.rs
+++ b/tests/it/main.rs
@@ -41,6 +41,7 @@ mod docs;
 mod duckdb_sources;
 mod empty_outputs;
 mod events;
+mod exact_decimals;
 mod examples;
 mod excel;
 mod expand;
```

- [x] **Step 2: See them fail**

Run: `dev/run test --test it exact_decimals::`

Expected: 6 of 8 fail. `a_number_beside_anything_else_stays_a_double` and `a_variable_stays_a_double_unless_it_is_cast` pass before and after: they hold what must not change.

- [x] **Step 3: Write the planner**

Create `src/project/exact_decimals.rs`:

```rust
//! `exact_decimals = true`: a number with a point that is calculated with a `DECIMAL` is one too,
//! as a whole number is anyway. DataFusion reads `1.19` as a `DOUBLE`, and a `DECIMAL` times that
//! is a `DOUBLE`, which can't hold most amounts exactly: 2.50 * 1.19 is 2.9749999999999996.
//!
//! DataFusion's own setting, `parse_float_as_decimal`, makes every such number a `DECIMAL`, also
//! beside a `DOUBLE`. Then `v > 1.5` fails when a `v` is NaN or above 10^15, `coalesce(v, 0.0)`
//! is a `DECIMAL`, and `1.0 * 2 / 3` is 0.66666. So this changes only a calculation that has a
//! `DECIMAL` on one side.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::{BinaryExpr, Case};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{Expr, ExprSchemable, Operator};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use std::sync::Arc;

/// The most digits of a `DECIMAL` in 128 bits.
const MAX_DIGITS: usize = 38;

pub(crate) fn turn_on(ctx: &mut SessionContext) -> Result<()> {
    ctx.register_expr_planner(Arc::new(ExactDecimals))
}

#[derive(Debug)]
struct ExactDecimals;

impl ExprPlanner for ExactDecimals {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        use BinaryOperator::{Divide, Minus, Modulo, Multiply, Plus};
        let RawBinaryExpr { op, left, right } = expr;
        let (mut left, mut right) = (left, right);
        if matches!(op, Plus | Minus | Multiply | Divide | Modulo) {
            // One without a type, such as a variable, is for DataFusion to judge.
            let types = (left.get_type(schema), right.get_type(schema));
            match types {
                (Ok(l), Ok(DataType::Float64)) if l.is_decimal() => {
                    right = exact(&right, schema).unwrap_or(right);
                }
                (Ok(DataType::Float64), Ok(r)) if r.is_decimal() => {
                    left = exact(&left, schema).unwrap_or(left);
                }
                _ => {}
            }
        }
        Ok(PlannerResult::Original(RawBinaryExpr { op, left, right }))
    }
}

/// `expr` without a `DOUBLE` in it, if only numbers written in the SQL made it one. A division
/// among them stays: as a `DECIMAL`, 1 / 3.0 is 0.3333.
fn exact(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    let of = |expr: &Expr| exact(expr, schema);
    match expr {
        Expr::Literal(value, metadata) => {
            Some(Expr::Literal(exact_number(value)?, metadata.clone()))
        }
        Expr::Negative(inner) => Some(Expr::Negative(Box::new(of(inner)?))),
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply) =>
        {
            let (left, right) = (Box::new(of(left)?), Box::new(of(right)?));
            Some(Expr::BinaryExpr(BinaryExpr::new(left, *op, right)))
        }
        Expr::Case(case) => {
            let then = case.when_then_expr.iter();
            let then: Option<_> = then
                .map(|(when, then)| Some((when.clone(), Box::new(of(then)?))))
                .collect();
            let other = match &case.else_expr {
                Some(other) => Some(Box::new(of(other)?)),
                None => None,
            };
            Some(Expr::Case(Case::new(case.expr.clone(), then?, other)))
        }
        _ => {
            let data_type = expr.get_type(schema).ok()?;
            (data_type.is_integer() || data_type.is_decimal()).then(|| expr.clone())
        }
    }
}

/// The number as it is written, with no more digits than it needs. `None` for one with too many,
/// such as 1e300, and for what isn't a number.
fn exact_number(value: &ScalarValue) -> Option<ScalarValue> {
    let text = match value {
        ScalarValue::Null => return Some(ScalarValue::Null),
        // The shortest text that gives this DOUBLE, which is the one in the SQL.
        ScalarValue::Float64(Some(number)) if number.is_finite() => number.to_string(),
        ScalarValue::Int64(Some(number)) => number.to_string(),
        _ => return None,
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let digits = format!("{whole}{fraction}").parse::<i128>().ok()?;
    let needed = digits.unsigned_abs().to_string().len().max(fraction.len());
    (needed <= MAX_DIGITS)
        .then(|| ScalarValue::Decimal128(Some(digits), needed as u8, fraction.len() as i8))
}
```

- [x] **Step 4: Read the setting, and use it in every session that reads the project's SQL**

`session()` stays for `outputs/snapshot.rs`, which reads none. `session_with` becomes private, so that nobody takes it for a session with the settings.

```diff
--- a/src/describe/catalog.rs
+++ b/src/describe/catalog.rs
@@ -21,7 +21,7 @@ use crate::project::dag::Model;
 use crate::project::history::with_versions;
 use crate::project::loaded::Loaded;
 use crate::project::output_paths::output_root;
-use crate::project::session::session;
+use crate::project::session::project_session;
 use crate::project::settings::{Every, Materialization};
 use crate::project::vars;
 use crate::storage::location::{register_object_stores, Location};
@@ -487,7 +487,7 @@ async fn plan_lineage(
     work: &Work<'_>,
     locations: &[Location],
 ) -> Result<BTreeMap<String, ModelLineage>> {
-    let ctx = session()?;
+    let ctx = project_session(work.config(), None)?;
     register_object_stores(&ctx, locations.iter())?;
     let ctx = &ctx;
     let sources = work
@@ -683,7 +683,7 @@ pub async fn catalog(work: &Work<'_>) -> Result<Catalog> {
         .filter_map(|(name, file)| file_location(work.root(), name, file).ok())
         .chain([root.clone()])
         .collect();
-    let ctx = session()?;
+    let ctx = project_session(work.config(), None)?;
     register_object_stores(&ctx, locations.iter())?;
     let state = read_saved(&ctx, &root).await?;
 
--- a/src/engine/load.rs
+++ b/src/engine/load.rs
@@ -70,6 +70,7 @@ impl Loading {
             .with_settings(&cfg.models.settings)?
             .with_destinations(&cfg.models.settings, &self.connectors)?
             .with_parquet_defaults(&defaults)
+            .with_exact_decimals(cfg.exact_decimals)
             .with_vars(&vars);
         metrics::validate(&cfg, &dag)?;
         unit_tests::validate(&cfg, &dag)?;
--- a/src/engine/unit_tests.rs
+++ b/src/engine/unit_tests.rs
@@ -13,7 +13,7 @@ use crate::project::config::{Config, Source, UnitTest};
 use crate::project::dag::{Dag, Model};
 use crate::project::loaded::Loaded;
 use crate::project::selector::Selector;
-use crate::project::session::session;
+use crate::project::session::project_session;
 use crate::project::vars;
 use crate::storage::location::Location;
 use anyhow::{anyhow, bail, Context, Result};
@@ -201,7 +201,7 @@ pub async fn run(loaded: &Loaded) -> Result<Vec<Outcome>> {
             .dag()
             .get(test.model.as_deref().unwrap_or_default())
             .ok_or_else(|| anyhow!("unit test '{name}': unknown model"))?;
-        let failure = match run_case(test, model, &known).await {
+        let failure = match run_case(loaded, test, model, &known).await {
             Ok(failure) => failure,
             Err(e) => Some(format!(
                 "{:#}",
@@ -366,11 +366,12 @@ fn render_rows(names: &[String], arrays: &[ArrayRef], count: usize) -> Result<Ve
 
 /// `Ok(None)` when the case passes, `Ok(Some(detail))` when the rows differ.
 async fn run_case(
+    loaded: &Loaded,
     test: &UnitTest,
     model: &Model,
     known: &HashMap<String, Known>,
 ) -> Result<Option<String>> {
-    let ctx = session()?;
+    let ctx = project_session(loaded.config(), None)?;
     for table in model.deps.iter().chain(&model.sources) {
         let Some(rows) = test.given.get(table) else {
             bail!("no given rows for table '{table}'");
--- a/src/inputs/sources.rs
+++ b/src/inputs/sources.rs
@@ -15,7 +15,7 @@ use crate::project::config::{
 use crate::project::dag::{reads, Dag, Model};
 use crate::project::loaded::Loaded;
 use crate::project::output_paths::output_root;
-use crate::project::session::session_with;
+use crate::project::session::project_session;
 use crate::storage::folder_files::{folders, list, read_files};
 use crate::storage::location::{register_object_stores, Location, Scheme};
 use crate::util::errors::{ErrorKind, ResultExt};
@@ -45,7 +45,7 @@ pub(crate) fn output_context(
     loaded: &Loaded,
     limit: Option<&MemoryLimit>,
 ) -> Result<SessionContext> {
-    let ctx = session_with(limit)?;
+    let ctx = project_session(loaded.config(), limit)?;
     register_object_stores(&ctx, [&output_root(loaded)?])?;
     Ok(ctx)
 }
--- a/src/outputs/state/fingerprint.rs
+++ b/src/outputs/state/fingerprint.rs
@@ -29,6 +29,7 @@ pub(super) fn fingerprint(model: &Model) -> String {
         deletes,
         keep_history,
         needed_vars,
+        exact_decimals,
         // The key the fingerprint is saved under.
         name: _,
         // A model that moves to another folder is the same.
@@ -102,6 +103,10 @@ pub(super) fn fingerprint(model: &Model) -> String {
     if !needed_vars.is_empty() {
         format!("{:?}", canonical_vars(model)).hash(&mut hasher);
     }
+    // It can change any model's numbers, and those of the views it reads. Every model has it.
+    if *exact_decimals {
+        "exact decimals".hash(&mut hasher);
+    }
     format!("{:016x}", hasher.finish())
 }
 
--- a/src/project.rs
+++ b/src/project.rs
@@ -4,6 +4,7 @@
 pub mod config;
 pub mod connector;
 pub mod dag;
+pub(crate) mod exact_decimals;
 pub mod files;
 pub(crate) mod history;
 pub mod loaded;
--- a/src/project/config.rs
+++ b/src/project/config.rs
@@ -76,6 +76,9 @@ pub struct Config {
     /// Lock a remote `output_dir` while a command writes to it. A local one always is.
     #[serde(default)]
     pub remote_lock: bool,
+    /// Whether a number with a point is a `DECIMAL` where it is calculated with one.
+    #[serde(default)]
+    pub exact_decimals: bool,
     /// Parquet write defaults for every model that doesn't set its own.
     #[serde(default)]
     pub compression: Option<String>,
--- a/src/project/dag.rs
+++ b/src/project/dag.rs
@@ -72,6 +72,8 @@ pub struct Model {
     /// `vars` of this model and of every view it reads, transitively: what
     /// decides its output besides its SQL.
     pub needed_vars: Values,
+    /// Whether numbers with a point are read as `exact_decimals` says.
+    pub exact_decimals: bool,
     /// Settings from the model's `-- pqflow:` header, kept so config
     /// settings can be merged in later.
     pub(crate) header: ModelSettings,
@@ -212,6 +214,7 @@ impl Dag {
                 variables: variables.clone(),
                 vars: Values::new(),
                 needed_vars: Values::new(),
+                exact_decimals: false,
                 header: header.clone(),
             }
             .resolve(&ModelSettings::default())?;
@@ -291,6 +294,14 @@ impl Dag {
         }
     }
 
+    /// Whether `pqflow.toml` sets `exact_decimals`: it is for the whole project.
+    pub fn with_exact_decimals(mut self, on: bool) -> Self {
+        for model in &mut self.models {
+            model.exact_decimals = on;
+        }
+        self
+    }
+
     /// Give each model the values of its variables, and the values it
     /// needs through the views it reads (models are in run order).
     pub fn with_vars(self, values: &Values) -> Self {
--- a/src/project/session.rs
+++ b/src/project/session.rs
@@ -1,8 +1,9 @@
 //! DataFusion sessions, and how a `memory_limit` shapes them: the spilling pool,
 //! the partitions each operator gets, and the error that names the limit.
 
-use crate::project::config::MemoryLimit;
+use crate::project::config::{Config, MemoryLimit};
 use crate::project::dag::Model;
+use crate::project::exact_decimals;
 use crate::storage::parquet_footer::FIRST_READ_BYTES;
 use crate::util::errors::causes;
 use anyhow::Result;
@@ -14,11 +15,24 @@ use datafusion::execution::SessionStateBuilder;
 use datafusion::prelude::*;
 use std::sync::Arc;
 
-/// A SessionContext with no tables and no object stores registered.
+/// A SessionContext with no tables and no object stores registered, for what reads no SQL of the
+/// project. One that does needs `project_session`.
 pub(crate) fn session() -> Result<SessionContext> {
     session_with(None)
 }
 
+/// One that reads SQL as the project's settings say.
+pub(crate) fn project_session(
+    config: &Config,
+    limit: Option<&MemoryLimit>,
+) -> Result<SessionContext> {
+    let mut ctx = session_with(limit)?;
+    if config.exact_decimals {
+        exact_decimals::turn_on(&mut ctx)?;
+    }
+    Ok(ctx)
+}
+
 /// The most different keys of a join that a scan gets one by one, and not as a range.
 /// Measured on a database table of 5M rows with 100,000 keys: a join to 1,000 of them took
 /// Postgres a seventh of the time of one that reads the whole table, and MySQL three quarters.
@@ -29,7 +43,7 @@ const JOIN_KEYS: usize = 1000;
 /// parts has one for 8,192 rows in each: with 8 CPUs its own 128 KB is too little for any key.
 const JOIN_KEYS_SIZE: usize = 4 * 1024 * 1024;
 
-pub(crate) fn session_with(limit: Option<&MemoryLimit>) -> Result<SessionContext> {
+fn session_with(limit: Option<&MemoryLimit>) -> Result<SessionContext> {
     let runtime = runtime_builder(limit).build_arc()?;
     let mut config = SessionConfig::new();
     let optimizer = &mut config.options_mut().optimizer;
```

- [x] **Step 5: Run the tests again**

Run: `dev/run test --test it exact_decimals::`, then `dev/run test --lib fingerprint`

Expected: all pass, and no pinned hash has changed.

- [x] **Step 6: Make sure that the tests notice mistakes**

Try each, see the named test fail, and take it back:

| Mistake | Test that fails |
|---|---|
| leave the setting out of `fingerprint` | `turning_it_on_or_off_builds_the_tables_once` |
| `session()` in `catalog` (the one that reads the state) or in `run_case` | `unit_tests_and_the_catalog_calculate_as_a_run_does` |
| add `Operator::Divide` to `exact` | `a_number_beside_anything_else_stays_a_double` |
| drop the check that the other side is a `DECIMAL` | `a_number_beside_anything_else_stays_a_double` |

`plan_lineage` gets the setting too, so that no session reads SQL without it, but no test can notice: lineage has no types.

- [x] **Step 7: Document it**

````diff
--- a/docs/models.md
+++ b/docs/models.md
@@ -18,6 +18,7 @@
 - [Views](#views)
 - [Variables](#variables)
 - [Exact amounts](#exact-amounts)
+  - [For the whole project: `exact_decimals`](#for-the-whole-project-exact_decimals)
 
 ## Names
 A model has the name of its file, and SQL reads it by that name: `FROM Top` reads `models/Top.sql`. Without quotes,
@@ -493,3 +494,20 @@
 
 So cast each number that an amount is calculated with. A whole number needs no cast: `amount * 2` and `amount / 3` are
 `DECIMAL` already. A [variable](#variables) with a point is a `DOUBLE` as well: write `CAST($rate AS DECIMAL(4, 2))`.
+
+### For the whole project: `exact_decimals`
+With `exact_decimals = true` at the top of `pqflow.toml`, a number with a point is a `DECIMAL` where it is added to,
+subtracted from, multiplied with or divided by one, or the other way round. Then `amount * 1.19` is 2.9750 without a cast.
+It holds for models, checks, metrics, unit tests and `pqflow query`.
+
+- **What stays a `DOUBLE`.** A number anywhere else: beside a `DOUBLE` or a whole number, in a comparison, or in a function
+  such as `coalesce(price, 0.0)`. So does a rate from a column, a variable, or a function or division of numbers, as in
+  `amount * (19 / 100.0)`. Cast those. To keep a `DOUBLE`, write `amount * CAST(1.19 AS DOUBLE)`.
+- **Digits.** A product has the decimals of both sides, and a quotient four more than the amount: `amount / 1.19` is
+  2.100840. A `DECIMAL` has 38 digits. A result that needs more fails the model with `Arithmetic overflow` or
+  `would exceed max scale`, where a `DOUBLE` lost digits without a word. A Postgres `numeric` without a precision is
+  `DECIMAL(38, 20)`: times 1.19 it has 16 digits left before the point, and times 0.3333333333333333 only two. Cast it to
+  the digits that it needs, such as `DECIMAL(18, 2)`. Dividing by `0.0` fails too, as by `0`, and isn't infinite.
+- **Turning it on or off** builds every table once, as the numbers of any can change. An incremental model keeps the rows it
+  has. If the type of a column changes, it fails and asks for `--full-refresh`, which needs all rows to be in the source
+  still; to keep the type instead, cast the column to `DOUBLE`.
--- a/docs/troubleshooting.md
+++ b/docs/troubleshooting.md
@@ -94,7 +94,8 @@
 pqflow that wrote `amount` as a float. Run `pqflow gen-data` again.
 
 **An amount is one cent off, or prints like `2.9749999999999996`.** It was multiplied with a number such as `1.19`,
-which is a `DOUBLE`. Cast the number: `amount * CAST(1.19 AS DECIMAL(4, 2))` ([Exact amounts](models.md#exact-amounts)).
+which is a `DOUBLE`. Cast the number: `amount * CAST(1.19 AS DECIMAL(4, 2))`, or set `exact_decimals = true`
+([Exact amounts](models.md#exact-amounts)).
 
 **`source 'orders' (...) overlaps output_dir (...)`.** `output_dir` or a model's output
 would land on (or inside) a source, so pqflow refused to start and wrote nothing. Point
--- a/CHANGELOG.md
+++ b/CHANGELOG.md
@@ -11,7 +11,7 @@ the page that describes it. The headings, in this order, are **Breaking**, **Dep
 
 No model is built again after the upgrade, except once those with a source folder that also has files that aren't read
 (the second entry under "Fixed"). To go back to 0.4.1, first move all models and SQL tests out of their subfolders and
-remove `tags`: 0.4.1 refuses both. The outputs can stay.
+remove `tags`: 0.4.1 refuses both. It ignores `exact_decimals` without a warning, so cast the numbers first. The outputs can stay.
 
 ### Added
 - Models and SQL tests can be in subfolders of `models/` and `data_tests/`. The folder isn't part of the name, so moving a
@@ -21,6 +21,9 @@ remove `tags`: 0.4.1 refuses both. The outputs can stay.
   ([Run part of the graph](docs/running.md#run-part-of-the-graph), [Tags](docs/models.md#tags))
 - `publish` can have the type `adbc`, to publish through an ADBC driver. So far only PostgreSQL's is tested, and others
   are refused ([Publishing through ADBC](docs/outputs.md#publishing-through-adbc))
+- `exact_decimals = true` in `pqflow.toml` calculates a `DECIMAL` with a number such as `1.19` exactly. Without it the result
+  is a `DOUBLE`, as before, and some amounts get another cent when they are rounded. Turning it on builds every table once
+  ([Exact amounts](docs/models.md#exact-amounts))
 
 ### Changed
 - A link in `models/` or `data_tests/` to a folder with `.sql` files gives a warning, as they aren't read
--- a/dev/affected.map
+++ b/dev/affected.map
@@ -152,6 +152,7 @@ src/interface/*                              tests
 src/events/*                                 tests
 src/project/config*                          tests
 src/project/dag.rs                           tests upgrade
+src/project/exact_decimals.rs                tests cluster upgrade
 src/project/selector.rs                      tests
 src/project/vars.rs                          tests upgrade
 src/project/history.rs                       tests cluster databases upgrade
--- a/dev/docs.map
+++ b/dev/docs.map
@@ -22,6 +22,7 @@ src/project/settings.rs                docs/models.md docs/configuration.md docs
 src/project/dag.rs                     docs/models.md docs/running.md
 src/project/selector.rs                docs/running.md
 src/project/vars.rs                    docs/models.md
+src/project/exact_decimals.rs          docs/models.md
 src/project/history.rs                 docs/models.md
 src/project/loaded.rs                  docs/architecture.md
 src/project/files.rs                   docs/library.md docs/architecture.md
--- a/docs/architecture.md
+++ b/docs/architecture.md
@@ -60,7 +60,7 @@ between them, and `engine/load.rs` alone names pqflow's own types. `tests/it/lay
 - `settings.rs` — what a model's settings mean and the rules between them; `dag.rs` — models, their order, stages and what each reads; `selector.rs` — which models `--select` picks; `vars.rs` — `$key` variables in SQL; `history.rs` — the columns that `keep_history` adds to an output
 - `files.rs` — `ProjectFiles`: where the text of the config, the models and the SQL tests comes from, a folder with its subfolders or the program that uses the library
 - `loaded.rs` — `Loaded`: the folder, the config, the models and the variables of one load, which never change after it
-- `output_paths.rs` — where outputs are; `session.rs` — DataFusion sessions and memory limits
+- `output_paths.rs` — where outputs are; `session.rs` — DataFusion sessions and memory limits; `exact_decimals.rs` — reads the numbers in SQL as `exact_decimals` says
 
 `inputs/` — opening what a project reads:
 - `work.rs` — `Work`: a loaded project and the sources that one command has opened, so that it asks for none twice
--- a/docs/configuration.md
+++ b/docs/configuration.md
@@ -12,6 +12,9 @@ memory_limit = "2GB"
 # Optional: one run at a time on a remote output_dir (see "Locking a remote output_dir")
 # remote_lock = true
 
+# Optional: calculate amounts with numbers such as 1.19 exactly (see "Exact amounts")
+# exact_decimals = true
+
 # Optional: compute large models on a Ballista cluster (see "Large models on a cluster")
 # [cluster]
 # scheduler = "${PQFLOW_SCHEDULER}"
@@ -79,6 +82,9 @@ a [Google Sheet](sources.md#google-sheets) and takes only `type`, `url`, `sheet`
 `remote_lock` is `true` or `false`, the default: whether commands lock a remote `output_dir` while they write to it
 ([locking a remote output_dir](outputs.md#locking-a-remote-output_dir)).
 
+`exact_decimals` is `true` or `false`, the default: whether a number with a point is a `DECIMAL` where it is calculated with
+one ([exact amounts](models.md#for-the-whole-project-exact_decimals)). Changing it builds every table once.
+
 | Model setting | Values | Default |
 |---------------|--------|---------|
 | `partition_by` | column names ([some characters](models.md#partitioned-output) can't be in them) | none: one `.parquet` file |
--- a/docs/running.md
+++ b/docs/running.md
@@ -54,6 +54,7 @@ skips a model (printing `- name  up to date`) when all of this still holds:
 - its SQL, the variable values it uses and the settings that decide its output are the same:
   `partition_by`, `materialized` with `updated_at`, `lookback`, `refresh`, `target_rows_per_file`,
   `sort_by`, `unique_key`, `delete_when`, `delete_missing`, `keep_history` and the [Parquet write options](outputs.md#parquet-write-options).
+  [`exact_decimals`](models.md#for-the-whole-project-exact_decimals) is one for all models.
   Changing `on_schema_change`, `memory_limit`, `keep_snapshots`, `cluster`, `tags` or `publish` rebuilds nothing;
 - every source has the same path in `pqflow.toml`, and [the files that it reads](sources.md#subfolders)
   are the same, each with the same modification time and size (a remote source's objects are
--- a/wiki/Coming-from-dbt.md
+++ b/wiki/Coming-from-dbt.md
@@ -44,6 +44,7 @@ pqflow borrows dbt's way of working: one `SELECT` per model, a graph worked out
 - **There is no `build` command.** `pqflow run --test` tests each model as it is built, doesn't publish one that fails, and doesn't build what reads it. It leaves out unit tests, `freshness` and checks on sources, so schedule `pqflow run --test && pqflow test`.
 - **`--select` takes one selector**: a model, `tag:<tag>` or `path:<folder>`, with `+` on either side. A path starts below `models/`. There is no list of selectors, no `--exclude`, and a folder can't have settings or tags of its own.
 - **The dialect is DataFusion's.** See its [SQL reference](https://datafusion.apache.org/user-guide/sql/index.html).
+- **A number with a point is a `DOUBLE`**, not an exact number as in most warehouses, so `amount * 1.19` can be a cent off. Set `exact_decimals = true`, or cast the number: see [Exact amounts](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#exact-amounts).
 
 ## Porting a model
 
````

- [x] **Step 8: Check and commit**

Run: `dev/run check`, then `dev/run test`

Expected: everything passes.

```bash
git add src tests docs wiki dev CHANGELOG.md
git commit -m "feat: add exact_decimals, for exact amounts with numbers such as 1.19"
```

---

### Task 3: The same on a cluster

`Remote::rows` makes a session of its own and plans the model's SQL there. Without this task a model has another cent when it runs on the cluster.

**Files:**
- Modify: `src/engine/cluster/remote.rs`, `tests/it/cluster.rs`

- [x] **Step 1: Write the failing test**

```diff
--- a/tests/it/cluster.rs
+++ b/tests/it/cluster.rs
@@ -389,6 +389,44 @@ async fn the_production_example_gives_the_same_rows() {
     assert_same(&remote, &local).await;
 }
 
+/// The model's SQL is planned in a session of the cluster's, apart from pqflow's own.
+#[tokio::test]
+#[ignore]
+async fn exact_decimals_gives_the_same_rows() {
+    let folder = folder();
+    upload(
+        &folder,
+        "orders.csv",
+        b"id,amount\n1,2.50\n2,7.50\n".to_vec(),
+    )
+    .await;
+    let cluster = Cluster::start();
+    let project = TempProject::new();
+    let sources = sources(&folder, &[("orders", "orders.csv")]);
+    let config = cluster.config();
+    project.write(
+        "pqflow.toml",
+        &format!("output_dir = \"out\"\nexact_decimals = true\n[sources]\n{sources}{config}"),
+    );
+    let gross = "SELECT id, CAST(amount AS DECIMAL(10, 2)) * 1.19 AS gross FROM orders";
+    let view = format!("-- pqflow: materialized=view\n{gross}");
+    write_models(&project, "", &[("local", gross), ("rates", &view)]);
+    write_models(
+        &project,
+        ALWAYS,
+        &[("big", gross), ("read", "SELECT * FROM rates")],
+    );
+
+    let stats = run(&project).await.unwrap();
+
+    assert_eq!(stats.iter().filter(|s| s.cluster).count(), 2, "{stats:?}");
+    let loaded = load_project(project.path()).unwrap();
+    let ctx = context_with_models(&Work::on(&loaded)).await.unwrap();
+    let expected = summary(&ctx, "local").await;
+    assert_eq!(summary(&ctx, "big").await, expected);
+    assert_eq!(summary(&ctx, "read").await, expected);
+}
+
 /// 40 days of orders; `changed` corrects recent ones and adds a day.
 async fn write_orders(dir: &Path, changed: bool) -> Vec<u8> {
     let (days, bump) = if changed { (41, 1) } else { (40, 0) };
```

- [x] **Step 2: See it fail**

Run: `dev/run cluster-1` (one test alone can't be chosen)

Expected: only `exact_decimals_gives_the_same_rows` fails, as the sums of `big` and `local` differ.

- [x] **Step 3: Add the planner**

```diff
--- a/src/engine/cluster/remote.rs
+++ b/src/engine/cluster/remote.rs
@@ -5,6 +5,7 @@ use crate::outputs::output::{register_view, Output};
 use crate::outputs::remote_output::objects;
 use crate::outputs::state::State;
 use crate::project::dag::{reads, Model};
+use crate::project::exact_decimals;
 use crate::project::loaded::Loaded;
 use crate::project::vars;
 use crate::util::column_types::portable_type;
@@ -114,9 +115,12 @@ impl Job {
             .with_default_features()
             .with_config(config)
             .build();
-        let cluster = SessionContext::remote_with_state(&self.scheduler, state)
+        let mut cluster = SessionContext::remote_with_state(&self.scheduler, state)
             .await
             .with_context(|| format!("using the cluster at {}", self.scheduler))?;
+        if self.model.exact_decimals {
+            exact_decimals::turn_on(&mut cluster)?;
+        }
         for (table, provider) in &self.tables {
             cluster.register_table(table.as_str(), Arc::clone(provider))?;
         }
```

- [x] **Step 4: Check everything**

Run: `dev/run changed`, then `dev/run interface`

Expected: both end without a failure. `changed` also names pages that the change left untouched (`docs/sources.md` for `sources.rs` and others). They stay true, so the pull request gets the line `Docs: not needed, because the setting is described in docs/models.md`. The storage suites, the cluster and the upgrade are in it; `upgrade` shows that no model is built again.

- [x] **Step 5: Commit**

```bash
git add src tests
git commit -m "feat: calculate exactly on a cluster too"
```

---

## After the merge, in pqflow-testbed

Put an image with this into `pqflow-version`, set `exact_decimals = true`, and write the reports that avoid numbers with a point (`rep_ledger_check.sql`, `rep_supplier_invoices.sql`) the plain way. E16 should then become `native`. That is work of its own.
