//! Every Parquet write of a model's rows, and the executed plans `--analyze` prints.
//!
//! `write_staged` is the only writer, so every way of building an output gets the
//! model's Parquet settings, sort order and portable types.

use crate::dag::{Model, SortKey};
use crate::location::Location;
use crate::output_paths::output_url;
use crate::output_types::portable_types;
use crate::partition_case::check_staged;
use crate::partition_types;
use crate::row_cache::cache_rows;
use crate::sql::quote_ident;
use crate::write_checks::check_bloom_columns;
use anyhow::{bail, Result};
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{Int64Type, UInt64Type};
use datafusion::common::config::{TableParquetOptions, HIVE_DEFAULT_PARTITION_NAME};
use datafusion::datasource::file_format::format_as_file_type;
use datafusion::datasource::file_format::parquet::ParquetFormatFactory;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::logical_expr::{LogicalPlanBuilder, SortExpr};
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The executed plans of one model's write, in execution order, each with
/// its label; kept only when `--analyze` asks for them.
pub(crate) type Blocks = Vec<(String, Arc<dyn ExecutionPlan>)>;

/// Where a model's write path keeps the plans it executed. Off, it keeps nothing.
#[derive(Debug, Clone, Default)]
pub(crate) struct Plans(Option<Arc<Mutex<Blocks>>>);

impl Plans {
    pub(crate) fn new(on: bool) -> Self {
        Plans(on.then(Default::default))
    }

    pub(crate) fn push(&self, label: &str, plan: &Arc<dyn ExecutionPlan>) {
        if let Some(blocks) = &self.0 {
            blocks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((label.to_string(), plan.clone()));
        }
    }

    pub(crate) fn take(&self) -> Blocks {
        self.0.as_ref().map_or_else(Vec::new, |blocks| {
            std::mem::take(
                &mut *blocks
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            )
        })
    }
}

/// What `DataFrame::write_parquet` does, keeping the executed plan: a COPY of
/// `df` to `url`, with `single_file_output` set only when given. Returns the rows
/// written and that plan.
async fn copy_parquet(
    df: DataFrame,
    url: &str,
    single_file: Option<bool>,
    partition_by: Vec<String>,
    parquet: TableParquetOptions,
    plans: &Plans,
    label: &str,
) -> Result<(u64, Arc<dyn ExecutionPlan>)> {
    let (state, plan) = df.into_parts();
    let mut sink = HashMap::new();
    if let Some(single) = single_file {
        sink.insert("single_file_output".to_string(), single.to_string());
    }
    let file_type = format_as_file_type(Arc::new(ParquetFormatFactory::new_with_options(parquet)));
    let copy =
        LogicalPlanBuilder::copy_to(plan, url.into(), file_type, sink, partition_by)?.build()?;
    let df = DataFrame::new(state, copy);
    let task_ctx = Arc::new(df.task_ctx());
    let physical = df.create_physical_plan().await?;
    let batches = collect(physical.clone(), task_ctx).await?;
    plans.push(label, &physical);
    Ok((written_rows(&batches), physical))
}

/// The Parquet options of `df`'s files: the model's settings, and the types of
/// its partition columns.
fn parquet_options(df: &DataFrame, model: &Model) -> Result<TableParquetOptions> {
    let (session, _) = df.clone().into_parts();
    let mut parquet = model
        .parquet
        .options(&session.default_table_options().parquet);
    partition_types::record(&mut parquet, model, df.schema())?;
    Ok(parquet)
}

/// Write one file with `df`'s columns and no rows under `staging`, for a
/// directory output that has none: DataFusion creates no file for it, and a
/// directory without files has no columns to read. A partition value can only
/// be a directory name, so the file goes in the NULL partition, which reads
/// back in the types the file records.
pub(crate) async fn write_empty(df: DataFrame, model: &Model, staging: &Location) -> Result<()> {
    let df = portable_types(df)?;
    let parquet = parquet_options(&df, model)?;
    let partition_by: Vec<&str> = model.partition_by.iter().map(String::as_str).collect();
    let file = model
        .partition_by
        .iter()
        .fold(staging.clone(), |dir, column| {
            dir.join(&format!("{column}={HIVE_DEFAULT_PARTITION_NAME}"))
        })
        .join("empty.parquet");
    // The planner sees that no row is wanted and does not run the SELECT.
    let df = df.limit(0, Some(0))?.drop_columns(&partition_by)?;
    let (url, plans) = (file.url(), Plans::default());
    copy_parquet(df, &url, Some(true), Vec::new(), parquet, &plans, "empty").await?;
    Ok(())
}

/// Name of the column that numbers the files of a chunked write; it is never
/// written.
const CHUNK_COLUMN: &str = "__pqflow_chunk";

/// Write `df` under `staging` and return the rows written: one file (a table),
/// or the model's `partition_by` layout. With `target_rows_per_file`, the
/// rows are numbered within each partition and written one chunk of that many
/// rows per pass, because DataFusion has no per-file row cap for partitioned
/// writes. Each pass adds its own files to `staging`. A directory write of no
/// rows stages nothing (see `write_empty`). The executed plans go to `plans`,
/// an unchunked write under `label`.
pub(crate) async fn write_staged(
    df: DataFrame,
    model: &Model,
    staging: &Location,
    plans: &Plans,
    label: &str,
) -> Result<u64> {
    check_bloom_columns(model, &df)?;
    let df = portable_types(df)?;
    let url = output_url(model, staging);
    let sort = sort_exprs(model);
    let df = sorted(df, &sort)?;
    // DataFusion spreads an unpartitioned write over several files; one writer
    // keeps each file's rows in order.
    let df = if sort.is_empty() || !model.partition_by.is_empty() {
        df
    } else {
        one_writer(df)?
    };
    let parquet = parquet_options(&df, model)?;
    let layout = || {
        if model.partition_by.is_empty() {
            (Some(!model.writes_directory()), Vec::new())
        } else {
            (None, model.partition_by.clone())
        }
    };
    let Some(target) = model.target_rows_per_file else {
        let (single, partition_by) = layout();
        let (rows, write) =
            copy_parquet(df, &url, single, partition_by, parquet, plans, label).await?;
        check_staged(model, staging, &write)?;
        return Ok(rows);
    };
    // `with_column` would replace a model column of this name, and it would
    // then be dropped from the output.
    if df.schema().has_column_with_unqualified_name(CHUNK_COLUMN) {
        bail!(
            "model '{}' has a column named '{CHUNK_COLUMN}', which target_rows_per_file uses",
            model.name
        );
    }
    let partition = if model.partition_by.is_empty() {
        String::new()
    } else {
        let columns: Vec<String> = model.partition_by.iter().map(|c| quote_ident(c)).collect();
        format!("PARTITION BY {}", columns.join(", "))
    };
    let order = if model.sort_by.is_empty() {
        String::new()
    } else {
        let keys: Vec<String> = model.sort_by.iter().map(SortKey::sql_order).collect();
        format!("ORDER BY {}", keys.join(", "))
    };
    let chunk = df.parse_sql_expr(&format!(
        "(CAST(ROW_NUMBER() OVER ({partition} {order}) AS BIGINT) - 1) / {target}"
    ))?;
    // Cached so every pass sees the same row numbers.
    let numbered = cache_rows(df.clone().with_column(CHUNK_COLUMN, chunk)?, plans).await?;
    let last = numbered
        .clone()
        .aggregate(vec![], vec![max(ident(CHUNK_COLUMN))])?
        .collect()
        .await?
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().iter().flatten())
        .max();
    let mut rows = 0;
    let Some(last) = last else {
        return Ok(0);
    };
    let passes = last + 1;
    for k in 0..passes {
        let pass = numbered
            .clone()
            .filter(ident(CHUNK_COLUMN).eq(lit(k)))?
            .drop_columns(&[CHUNK_COLUMN])?;
        // The cache does not keep the order of the rows.
        let pass = sorted(pass, &sort)?;
        // One writer keeps a pass to one file.
        let pass = if model.partition_by.is_empty() {
            one_writer(pass)?
        } else {
            pass
        };
        let (single, partition_by) = layout();
        let pass_label = if label == "write" {
            format!("pass {} of {passes}", k + 1)
        } else {
            format!("{label} · pass {} of {passes}", k + 1)
        };
        let (written, write) = copy_parquet(
            pass,
            &url,
            single,
            partition_by,
            parquet.clone(),
            plans,
            &pass_label,
        )
        .await?;
        check_staged(model, staging, &write)?;
        rows += written;
    }
    Ok(rows)
}

/// The `sort_by` keys as sort expressions: ASC puts NULLs last and DESC first,
/// as `ORDER BY` does.
pub(crate) fn sort_exprs(model: &Model) -> Vec<SortExpr> {
    model.sort_by.iter().map(SortKey::sort_expr).collect()
}

/// `df` sorted by `sort`, or as it is when `sort` is empty.
fn sorted(df: DataFrame, sort: &[SortExpr]) -> Result<DataFrame> {
    if sort.is_empty() {
        return Ok(df);
    }
    Ok(df.sort(sort.to_vec())?)
}

/// `df` with DataFusion's unpartitioned writer limited to one file at a time
/// (it spreads the first batches over up to four). The option is changed on
/// the DataFrame's own copy of the session state, so a shared context is untouched.
pub(crate) fn one_writer(df: DataFrame) -> Result<DataFrame> {
    let (mut state, plan) = df.into_parts();
    state
        .config_mut()
        .options_mut()
        .set("datafusion.execution.minimum_parallel_output_files", "1")?;
    Ok(DataFrame::new(state, plan))
}

/// `write_parquet` returns one batch with a single `count` column.
pub(crate) fn written_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .filter_map(|b| b.column(0).as_primitive_opt::<UInt64Type>())
        .map(|a| a.iter().flatten().sum::<u64>())
        .sum()
}
