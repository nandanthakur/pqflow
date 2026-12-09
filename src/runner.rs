use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::settings::Materialization;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, UInt64Type};
use datafusion::common::ScalarValue;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::prelude::*;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Build a SessionContext with all sources registered.
async fn context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    let ctx = SessionContext::new();
    for (name, rel) in &cfg.sources {
        let path = project.join(rel);
        if !path.exists() {
            bail!(
                "source '{name}' not found at {} (try `pqflow gen-data` first)",
                path.display()
            );
        }
        ctx.register_parquet(
            name.as_str(),
            path.to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await
        .with_context(|| format!("registering source '{name}'"))?;
    }
    Ok(ctx)
}

/// `<output_dir>/<name>.parquet`, or the `<output_dir>/<name>/` directory
/// for a partitioned or incremental model.
pub(crate) fn model_output(project: &Path, cfg: &Config, model: &Model) -> PathBuf {
    let dir = project.join(&cfg.output_dir);
    if model.writes_directory() {
        dir.join(&model.name)
    } else {
        dir.join(format!("{}.parquet", model.name))
    }
}

/// Delete a model's previous output in either layout, so stale partitions
/// are never read and a layout switch leaves no second copy. Touches only
/// `<output_dir>/<name>.parquet` and `<output_dir>/<name>/`.
fn clear_output(project: &Path, cfg: &Config, name: &str) -> Result<()> {
    let dir = project.join(&cfg.output_dir);
    let file = dir.join(format!("{name}.parquet"));
    if file.is_file() {
        std::fs::remove_file(&file).with_context(|| format!("removing {}", file.display()))?;
    }
    let parts = dir.join(name);
    if parts.is_dir() {
        std::fs::remove_dir_all(&parts).with_context(|| format!("removing {}", parts.display()))?;
    }
    Ok(())
}

/// What a model run wrote.
enum Written {
    Rebuilt(u64),
    Appended(u64),
}

async fn write_model(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    model: &Model,
    full_refresh: bool,
) -> Result<Written> {
    let name = &model.name;
    let df = ctx
        .sql(&model.sql)
        .await
        .with_context(|| format!("planning model '{name}'"))?;
    check_columns(model, &df)?;

    let out = model_output(project, cfg, model);
    let append = matches!(model.materialization, Materialization::Incremental { .. })
        && out.is_dir()
        && !full_refresh;
    let df = match &model.materialization {
        Materialization::Incremental { updated_at } if append => {
            let newest = max_value(ctx, model, &out, updated_at).await?;
            let column = ident(updated_at);
            // Strictly newer rows only; a NULL watermark means the output has
            // no timestamps yet, so any non-NULL one is new.
            let filter = if newest.is_null() {
                column.is_not_null()
            } else {
                column.gt(lit(newest))
            };
            df.filter(filter)?
        }
        _ => {
            clear_output(project, cfg, name)?;
            df
        }
    };

    let options = if model.partition_by.is_empty() {
        DataFrameWriteOptions::new().with_single_file_output(!model.writes_directory())
    } else {
        DataFrameWriteOptions::new().with_partition_by(model.partition_by.clone())
    };
    let mut target = out.to_str().unwrap().to_string();
    if model.writes_directory() {
        target.push('/');
    }
    let result = df
        .write_parquet(&target, options, None)
        .await
        .with_context(|| format!("writing model '{name}'"))?;
    let rows = written_rows(&result);
    Ok(if append {
        Written::Appended(rows)
    } else {
        Written::Rebuilt(rows)
    })
}

/// Partition and watermark columns must be among the model's columns.
fn check_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let columns: Vec<&str> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let missing = |c: &String| !columns.contains(&c.as_str());
    if let Some(c) = model.partition_by.iter().find(|c| missing(c)) {
        bail!(
            "model '{}' partitions by '{c}', which is not one of its columns ({})",
            model.name,
            columns.join(", ")
        );
    }
    if let Materialization::Incremental { updated_at } = &model.materialization {
        if missing(updated_at) {
            bail!(
                "model '{}' uses updated_at '{updated_at}', which is not one of its columns ({})",
                model.name,
                columns.join(", ")
            );
        }
    }
    Ok(())
}

/// The largest `column` value in a model's existing output (NULL if none).
async fn max_value(
    ctx: &SessionContext,
    model: &Model,
    out: &Path,
    column: &str,
) -> Result<ScalarValue> {
    let batches = ctx
        .read_parquet(out.to_str().unwrap(), read_options(model))
        .await?
        .aggregate(vec![], vec![max(ident(column))])?
        .collect()
        .await
        .with_context(|| format!("reading the newest {column} of model '{}'", model.name))?;
    match batches.first() {
        Some(batch) if batch.num_rows() > 0 => Ok(ScalarValue::try_from_array(batch.column(0), 0)?),
        _ => Ok(ScalarValue::Null),
    }
}

/// `write_parquet` returns one batch with a single `count` column.
fn written_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .filter_map(|b| b.column(0).as_primitive_opt::<UInt64Type>())
        .map(|a| a.iter().flatten().sum::<u64>())
        .sum()
}

fn read_options(model: &Model) -> ParquetReadOptions<'static> {
    let partition_cols = model
        .partition_by
        .iter()
        .map(|c| (c.clone(), DataType::Utf8))
        .collect();
    ParquetReadOptions::default().table_partition_cols(partition_cols)
}

/// Make a model's output queryable by name. Partition columns come back from
/// the directory names, so they are read as text.
async fn register_model(ctx: &SessionContext, model: &Model, out: &Path) -> Result<()> {
    ctx.register_parquet(
        model.name.as_str(),
        out.to_str().unwrap(),
        read_options(model),
    )
    .await
    .with_context(|| format!("registering model '{}'", model.name))
}

/// Run the models in `selected` (all of them when `None`) in DAG order.
/// Unselected models are not rebuilt, but their existing outputs are
/// registered so selected models can read them.
#[derive(Debug, Default, Clone, Copy)]
pub struct RunOptions<'a> {
    /// Models to run; all of them when `None`.
    pub selected: Option<&'a BTreeSet<String>>,
    /// Rebuild incremental models from scratch instead of appending.
    pub full_refresh: bool,
}

pub async fn run(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    selected: Option<&BTreeSet<String>>,
) -> Result<()> {
    let options = RunOptions {
        selected,
        full_refresh: false,
    };
    run_with(project, cfg, dag, &options).await
}

pub async fn run_with(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
) -> Result<()> {
    let is_selected = |name: &str| options.selected.is_none_or(|s| s.contains(name));
    check_upstream_built(project, cfg, dag, &is_selected)?;

    let ctx = context(project, cfg).await?;
    std::fs::create_dir_all(project.join(&cfg.output_dir))?;

    for model in dag.models() {
        let name = &model.name;
        let out = model_output(project, cfg, model);
        let selected = is_selected(name);

        if selected {
            let t = Instant::now();
            let written = write_model(&ctx, project, cfg, model, options.full_refresh).await?;
            let detail = match written {
                Written::Appended(rows) => format!("+{rows} rows, incremental, "),
                Written::Rebuilt(rows) if model.materialization != Materialization::Table => {
                    format!("{rows} rows, incremental full build, ")
                }
                Written::Rebuilt(_) => String::new(),
            };
            println!(
                "✓ {name:<24} -> {}  ({detail}{:.2?})",
                out.display(),
                t.elapsed()
            );
        }

        // Make this model's output queryable by downstream models.
        if out.exists() {
            register_model(&ctx, model, &out).await?;
        } else if selected {
            bail!("model '{name}' produced no output");
        }
    }
    Ok(())
}

/// Fail before running anything if a selected model reads a model that will
/// not run and has no output yet.
fn check_upstream_built(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    is_selected: &impl Fn(&str) -> bool,
) -> Result<()> {
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        for dep in &model.deps {
            let built = dag
                .get(dep)
                .is_some_and(|d| model_output(project, cfg, d).exists());
            if !is_selected(dep) && !built {
                bail!(
                    "model '{}' reads '{dep}', which is not selected and has not been built; \
                     try --select +{}",
                    model.name,
                    model.name
                );
            }
        }
    }
    Ok(())
}

/// A context with every source and every model output built so far.
pub(crate) async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    let ctx = context(project, cfg).await?;
    for model in dag.models() {
        let out = model_output(project, cfg, model);
        if out.exists() {
            register_model(&ctx, model, &out).await?;
        }
    }
    Ok(ctx)
}

pub async fn query(project: &Path, cfg: &Config, dag: &Dag, sql: &str) -> Result<()> {
    let ctx = context_with_models(project, cfg, dag).await?;
    ctx.sql(sql).await?.show().await?;
    Ok(())
}

/// One line per model in run order: `name  <- dep, dep (source)`.
pub fn render_dag(dag: &Dag) -> String {
    let width = dag.models().iter().map(|m| m.name.len()).max().unwrap_or(0);
    dag.models()
        .iter()
        .map(|m| {
            let inputs: Vec<String> = m
                .sources
                .iter()
                .map(|s| format!("{s} (source)"))
                .chain(m.deps.iter().cloned())
                .collect();
            let inputs = if inputs.is_empty() {
                "(nothing)".to_string()
            } else {
                inputs.join(", ")
            };
            format!("{:<width$}  <- {inputs}\n", m.name)
        })
        .collect()
}
