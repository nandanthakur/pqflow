//! An incremental model with a `unique_key` and without `updated_at`: nothing says when a row
//! changed, so a run reads the whole SELECT and compares it with the output.
//!
//! The rows that differ get the time of the run in the column `changed_at`, which
//! `project::history` adds and which is the model's `updated_at` from there on. So a merge, a
//! history and a publish work with it as with any other.
//!
//! A column that only says when or in which run a row was read, such as `now() AS loaded_at`, is
//! another one each time. It is no difference, and a row without any keeps its old value.

use crate::outputs::output::Output;
use crate::project::history::changed_at_type;
use crate::project::settings::{CHANGED_AT, VALID_FROM, VALID_TO};
use crate::project::vars;
use anyhow::{Context, Result};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Column, NullEquality, ScalarValue};
use datafusion::logical_expr::{JoinType, LogicalPlan, LogicalPlanBuilder, Volatility};
use datafusion::prelude::*;

const MICROS: i64 = 1_000_000;

/// The functions that give another value each time and aren't volatile to DataFusion, as they give
/// one value in all of a query.
const CLOCKS: [&str; 3] = ["now", "current_date", "current_time"];

pub(super) struct ByValue {
    /// The time that the changed rows get.
    time: ScalarValue,
    /// The columns that aren't compared.
    ignored: Vec<String>,
}

impl ByValue {
    /// For a run at `now`, in seconds since 1970. `has_rows` is about the output before it.
    pub(super) async fn of(
        ctx: &SessionContext,
        output: &Output<'_>,
        has_rows: bool,
        now: i64,
    ) -> Result<Option<Self>> {
        let model = output.model;
        if !model.by_value {
            return Ok(None);
        }
        // Later than every change before it, also twice in a second or when a clock goes back: a
        // history would take two versions of one time for the same one.
        let last = match has_rows {
            true => last_change(ctx, output).await?,
            false => None,
        };
        let now = now.saturating_mul(MICROS);
        let time = last.map_or(now, |last| now.max(last.saturating_add(1)));
        let plan = vars::plan_select(ctx, model).await?;
        let plan = plan.logical_plan();
        let fields = plan.schema().fields().iter().enumerate();
        let ignored = fields.filter(|(i, _)| is_of_the_run(plan, *i));
        Ok(Some(Self {
            time: ScalarValue::TimestampMicrosecond(Some(time), Some("UTC".into())),
            ignored: ignored.map(|(_, field)| field.name().clone()).collect(),
        }))
    }

    /// The columns that the output has, with the time of this run in each row.
    pub(super) fn stamp(&self, select: DataFrame) -> Result<DataFrame> {
        let has_versions = (select.schema()).has_column_with_unqualified_name(VALID_FROM);
        let rows = select.with_column(CHANGED_AT, lit(self.time.clone()))?;
        Ok(match has_versions {
            true => rows.with_column(VALID_FROM, lit(self.time.clone()))?,
            false => rows,
        })
    }

    /// The rows of `new` that aren't in `old`, which has the same columns and types.
    pub(super) fn changed(&self, new: DataFrame, old: DataFrame) -> Result<DataFrame> {
        self.changed_but_for(&[], new, old)
    }

    /// As `changed`, and without comparing `columns` either.
    pub(super) fn changed_but_for(
        &self,
        columns: &[&str],
        new: DataFrame,
        old: DataFrame,
    ) -> Result<DataFrame> {
        let is_compared = |column: &&str| {
            ![CHANGED_AT, VALID_FROM, VALID_TO].contains(column)
                && !columns.contains(column)
                && !self.ignored.iter().any(|ignored| ignored == column)
                && !column.starts_with("__pqflow_")
        };
        let schema = new.schema().clone();
        let names = schema.fields().iter().map(|f| f.name().as_str());
        let compared: Vec<&str> = names.filter(is_compared).collect();
        let keys = |side: &str| {
            let keys = compared.iter().map(|c| Column::new(Some(side), *c));
            keys.collect::<Vec<_>>()
        };
        let (state, new) = new.into_parts();
        let old = old.select_columns(&compared)?.into_unoptimized_plan();
        let old = LogicalPlanBuilder::from(old).alias("before")?.build()?;
        // The left side is held in memory. NULL is the same as NULL.
        let rows = LogicalPlanBuilder::from(old)
            .join_detailed(
                LogicalPlanBuilder::from(new).alias("now")?.build()?,
                JoinType::RightAnti,
                (keys("before"), keys("now")),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;
        let rows = DataFrame::new(state, rows);
        let names = schema
            .fields()
            .iter()
            .map(|f| ident(f.name()).alias(f.name()));
        Ok(rows.select(names.collect::<Vec<_>>())?)
    }
}

/// The newest `changed_at` of the output, in microseconds. `None` if it has no such column, as
/// the model had an `updated_at` of its own before.
async fn last_change(ctx: &SessionContext, output: &Output<'_>) -> Result<Option<i64>> {
    let rows = output.read(ctx).await;
    let rows = rows.with_context(|| format!("reading the output of '{}'", output.model.name))?;
    if !rows.schema().has_column_with_unqualified_name(CHANGED_AT) {
        return Ok(None);
    }
    let last = output.max_value(ctx, CHANGED_AT).await?;
    match last.cast_to(&changed_at_type())? {
        ScalarValue::TimestampMicrosecond(last, _) => Ok(last),
        _ => Ok(None),
    }
}

/// Whether the column `i` of `plan` is about the run that reads it and not about the row: made of
/// the clock or of random numbers, and of no column that isn't.
fn is_of_the_run(plan: &LogicalPlan, i: usize) -> bool {
    let inputs = plan.inputs();
    let of_input = |column: &Column| {
        let mut found = inputs.iter().filter_map(|input| {
            let i = input.schema().maybe_index_of_column(column)?;
            Some(is_of_the_run(input, i))
        });
        found.next().unwrap_or(false)
    };
    let of_expr = |expr: &Expr| {
        let has_clock = expr.exists(|e| Ok(asks_the_run(e))).unwrap_or(false);
        let columns = expr.column_refs();
        (has_clock || !columns.is_empty()) && columns.into_iter().all(of_input)
    };
    match plan {
        LogicalPlan::Projection(projection) => of_expr(&projection.expr[i]),
        LogicalPlan::SubqueryAlias(alias) => is_of_the_run(&alias.input, i),
        LogicalPlan::Union(union) => union.inputs.iter().all(|input| is_of_the_run(input, i)),
        LogicalPlan::Aggregate(aggregate) => {
            let exprs = aggregate.group_expr.iter().chain(&aggregate.aggr_expr);
            exprs.clone().count() == plan.schema().fields().len()
                && exprs.clone().nth(i).is_some_and(of_expr)
        }
        LogicalPlan::TableScan(_) => false,
        _ => {
            let (qualifier, field) = plan.schema().qualified_field(i);
            of_input(&Column::new(qualifier.cloned(), field.name()))
        }
    }
}

fn asks_the_run(expr: &Expr) -> bool {
    let Expr::ScalarFunction(function) = expr else {
        return false;
    };
    let is_volatile = function.func.signature().volatility == Volatility::Volatile;
    is_volatile || CLOCKS.contains(&function.name())
}
