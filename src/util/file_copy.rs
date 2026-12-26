//! Writing a DataFrame to files, as DataFusion's `COPY` does.
//!
//! When the rows fail part way, DataFusion still completes the file with those it got, at the
//! path it was given. So write to a staging path, and move the file into place on success.

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::UInt64Type;
use datafusion::common::file_options::file_type::FileType;
use datafusion::error::Result;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::DataFrame;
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
    let options = single_file
        .map(|single| ("single_file_output".to_string(), single.to_string()))
        .into_iter()
        .collect::<HashMap<_, _>>();
    let copy =
        LogicalPlanBuilder::copy_to(plan, url.into(), file_type, options, partition_by)?.build()?;
    let df = DataFrame::new(state, copy);
    let task_ctx = Arc::new(df.task_ctx());
    let physical = df.create_physical_plan().await?;
    let batches = collect(physical.clone(), task_ctx).await?;
    Ok((written_rows(&batches), physical))
}

/// A `COPY` returns one batch with a single `count` column.
fn written_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .filter_map(|b| b.column(0).as_primitive_opt::<UInt64Type>())
        .map(|a| a.iter().flatten().sum::<u64>())
        .sum()
}
