//! Writing a DataFrame to files, as DataFusion's `COPY` does.
//!
//! When the rows fail part way, DataFusion still completes the file with those it got, at the
//! path it was given. So write to a staging path, and move the file into place on success.
//!
//! The rows of a query that ends with `ORDER BY` are written in that order. DataFusion only
//! promises it for the query itself: when a cast comes after the sort (`portable_types`), it hands
//! the sorted rows out to several tasks and takes the results as they come. `without_split` takes
//! that step out of the plan. The tasks below the sort stay as they are.

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::UInt64Type;
use datafusion::common::file_options::file_type::FileType;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::error::Result;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{collect, ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::{DataFrame, Expr};
use std::collections::HashMap;
use std::sync::Arc;

/// Copies `df` to `url`, one file or a folder as `single_file` says; when it doesn't, DataFusion
/// goes by the path. Returns the rows written and the executed plan.
pub(crate) async fn copy_to(
    df: DataFrame,
    url: &str,
    file_type: Arc<dyn FileType>,
    single_file: Option<bool>,
    partition_by: Vec<String>,
) -> Result<(u64, Arc<dyn ExecutionPlan>)> {
    let (state, plan) = df.into_parts();
    let sorted = ends_sorted(&plan);
    let options = single_file
        .map(|single| ("single_file_output".to_string(), single.to_string()))
        .into_iter()
        .collect::<HashMap<_, _>>();
    let copy =
        LogicalPlanBuilder::copy_to(plan, url.into(), file_type, options, partition_by)?.build()?;
    let df = DataFrame::new(state, copy);
    let task_ctx = Arc::new(df.task_ctx());
    let mut physical = df.create_physical_plan().await?;
    if sorted {
        physical = without_split(physical)?;
    }
    let batches = collect(physical.clone(), task_ctx).await?;
    Ok((written_rows(&batches), physical))
}

/// Whether the last thing `plan` does to its rows is to sort them, but for a limit and for
/// picking, renaming and casting columns.
fn ends_sorted(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(_) => true,
        LogicalPlan::Limit(limit) => ends_sorted(&limit.input),
        LogicalPlan::Projection(columns) => {
            columns.expr.iter().all(is_column) && ends_sorted(&columns.input)
        }
        _ => false,
    }
}

fn is_column(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => is_column(&alias.expr),
        Expr::Cast(cast) => is_column(&cast.expr),
        _ => false,
    }
}

/// `plan` without the step between its sort and the file that splits the one stream of sorted
/// rows.
fn without_split(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    let [input] = children[..] else {
        return Ok(plan);
    };
    let input = input.clone();
    if plan.is::<RepartitionExec>() && input.output_partitioning().partition_count() == 1 {
        return Ok(input);
    }
    if plan.is::<DataSinkExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<ProjectionExec>()
    {
        return replace_children_if_necessary(plan, vec![without_split(input)?]);
    }
    Ok(plan)
}

/// A `COPY` returns one batch with a single `count` column.
fn written_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .filter_map(|b| b.column(0).as_primitive_opt::<UInt64Type>())
        .map(|a| a.iter().flatten().sum::<u64>())
        .sum()
}
