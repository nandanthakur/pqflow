use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::location::{register_s3_stores, Location};
use crate::report::{summary, ModelStats};
use crate::settings::Materialization;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, UInt64Type};
use datafusion::common::ScalarValue;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Instant;
use tokio::task::JoinSet;

/// Build a SessionContext with S3 stores for every bucket in the config and
/// all sources registered.
async fn context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    // DataFusion caches directory listings forever by default; pqflow appends
    // to model directories and re-reads them in the same session, so a cached
    // listing would hide the new files.
    let runtime = RuntimeEnvBuilder::new()
        .with_cache_manager(CacheManagerConfig::default().with_list_files_cache_limit(0))
        .build_arc()?;
    let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);

    let sources = cfg
        .sources
        .iter()
        .map(|(name, text)| {
            let loc = Location::parse(project, text).with_context(|| format!("source '{name}'"))?;
            Ok((name, loc))
        })
        .collect::<Result<Vec<_>>>()?;
    let root = output_root(project, cfg)?;
    register_s3_stores(&ctx, sources.iter().map(|(_, l)| l).chain([&root]))?;

    for (name, loc) in &sources {
        if !loc.exists(&ctx).await? {
            bail!("source '{name}' not found at {loc} (try `pqflow gen-data` first)");
        }
        ctx.register_parquet(name.as_str(), &loc.url(), ParquetReadOptions::default())
            .await
            .with_context(|| format!("registering source '{name}'"))?;
    }
    Ok(ctx)
}

fn output_root(project: &Path, cfg: &Config) -> Result<Location> {
    Location::parse(project, &cfg.output_dir).context("output_dir")
}

/// `<output_dir>/<name>.parquet`, or the `<output_dir>/<name>/` directory
/// for a partitioned or incremental model.
pub(crate) fn model_output(project: &Path, cfg: &Config, model: &Model) -> Result<Location> {
    let root = output_root(project, cfg)?;
    Ok(if model.writes_directory() {
        root.join(&model.name)
    } else {
        root.join(&format!("{}.parquet", model.name))
    })
}

/// Where a model is written before it replaces (or is added to) its output:
/// `<output_dir>/.<name>.staging`. The dot keeps it from ever being
/// `<name>.parquet` or `<name>/` of any model, so nothing reads it as an output.
fn staging_output(root: &Location, name: &str) -> Location {
    root.join(&format!(".{name}.staging"))
}

/// A finished rebuild replaces the previous output, so stale partitions are
/// never read. The staged output is moved to `out`, then the other layout
/// (`<name>.parquet` or `<name>/`) is removed, so a layout switch leaves no
/// second copy. Touches only those two paths.
async fn swap_in(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
    staging: &Location,
    out: &Location,
) -> Result<()> {
    let name = &model.name;
    // Nothing is staged when the query returned no rows in a directory layout.
    if staging.exists(ctx).await? {
        staging.rename_to(ctx, out).await?;
    } else {
        out.remove(ctx).await?;
    }
    if model.writes_directory() {
        root.join(&format!("{name}.parquet")).remove(ctx).await
    } else {
        root.join(name).remove(ctx).await
    }
}

/// What a model run wrote.
enum Written {
    Rebuilt(u64),
    Appended(u64),
}

async fn write_model(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
    out: &Location,
    full_refresh: bool,
) -> Result<Written> {
    let name = &model.name;
    let staging = staging_output(root, name);
    // Left behind by a run that was interrupted.
    staging.remove(ctx).await?;
    let df = ctx
        .sql(&model.sql)
        .await
        .with_context(|| format!("planning model '{name}'"))?;
    check_columns(model, &df)?;

    let append = matches!(model.materialization, Materialization::Incremental { .. })
        && !full_refresh
        && out.exists(ctx).await?;
    let df = match &model.materialization {
        Materialization::Incremental { updated_at } if append => {
            let newest = max_value(ctx, model, out, updated_at).await?;
            let column = ident(updated_at);
            // Strictly newer rows only; a NULL watermark means the output has
            // no timestamps yet, so any non-NULL one is new.
            let filter = if newest.is_null() {
                column.is_not_null()
            } else {
                column.gt(lit(newest))
            };
            check_append_schema(ctx, model, out, &df).await?;
            df.filter(filter)?
        }
        _ => df,
    };

    let options = if model.partition_by.is_empty() {
        DataFrameWriteOptions::new().with_single_file_output(!model.writes_directory())
    } else {
        DataFrameWriteOptions::new().with_partition_by(model.partition_by.clone())
    };
    let result = match df
        .write_parquet(&output_url(model, &staging), options, None)
        .await
    {
        Ok(result) => result,
        Err(e) => {
            let e = anyhow::Error::from(e).context(format!("writing model '{name}'"));
            return Err(match staging.remove(ctx).await {
                Ok(()) => e,
                Err(cleanup) => e.context(format!("and could not remove {staging}: {cleanup:#}")),
            });
        }
    };
    let rows = written_rows(&result);
    if append {
        staging.move_into(ctx, out).await?;
    } else {
        swap_in(ctx, root, model, &staging, out).await?;
    }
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
    out: &Location,
    column: &str,
) -> Result<ScalarValue> {
    let batches = ctx
        .read_parquet(output_url(model, out), read_options(model))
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

/// An append must not change the output's columns: names and types must match
/// (order and nullability do not matter). Partition columns are compared by
/// name only, because the existing output reads them back as text.
async fn check_append_schema(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    new: &DataFrame,
) -> Result<()> {
    let existing = ctx
        .read_parquet(output_url(model, out), read_options(model))
        .await
        .with_context(|| format!("reading the schema of model '{}'", model.name))?;
    let is_partition = |c: &str| model.partition_by.iter().any(|p| p == c);
    let mut problems = Vec::new();
    for field in new.schema().fields() {
        match existing.schema().field_with_name(None, field.name()) {
            Err(_) => problems.push(format!(
                "column '{}' is not in the existing output",
                field.name()
            )),
            Ok(old)
                if !is_partition(field.name())
                    && comparable(old.data_type()) != comparable(field.data_type()) =>
            {
                problems.push(format!(
                    "column '{}' changed type from {} to {}",
                    field.name(),
                    old.data_type(),
                    field.data_type()
                ));
            }
            Ok(_) => {}
        }
    }
    for field in existing.schema().fields() {
        if new.schema().field_with_name(None, field.name()).is_err() {
            problems.push(format!(
                "column '{}' is missing from the new rows",
                field.name()
            ));
        }
    }
    if !problems.is_empty() {
        bail!(
            "model '{}' cannot append to its output: {}; run `pqflow run --full-refresh` to rebuild it",
            model.name,
            problems.join("; ")
        );
    }
    Ok(())
}

/// Parquet reads text and binary back as the view types, so a model that
/// produces `Utf8` must not look changed.
fn comparable(t: &DataType) -> DataType {
    match t {
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        other => other.clone(),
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

/// The URL DataFusion reads or writes a model's output at. Directory outputs
/// end in `/`: on object stores DataFusion cannot check whether a path is a
/// directory, so without it the path is taken for a single file.
fn output_url(model: &Model, out: &Location) -> String {
    let url = out.url();
    if model.writes_directory() {
        format!("{url}/")
    } else {
        url
    }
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
async fn register_model(ctx: &SessionContext, model: &Model, out: &Location) -> Result<()> {
    ctx.register_parquet(
        model.name.as_str(),
        &output_url(model, out),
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
    /// Print each model's physical plan before running it.
    pub explain: bool,
    /// Most models to build at the same time; 0 means one per CPU.
    pub jobs: usize,
}

impl RunOptions<'_> {
    fn max_jobs(&self) -> usize {
        match self.jobs {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            n => n,
        }
    }
}

pub async fn run(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    selected: Option<&BTreeSet<String>>,
) -> Result<Vec<ModelStats>> {
    let options = RunOptions {
        selected,
        ..RunOptions::default()
    };
    run_with(project, cfg, dag, &options).await
}

/// Run the selected models in DAG order, printing a line per model as it
/// finishes and a summary at the end. Returns the per-model stats.
pub async fn run_with(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
) -> Result<Vec<ModelStats>> {
    let started = Instant::now();
    let is_selected = |name: &str| options.selected.is_none_or(|s| s.contains(name));
    let ctx = context(project, cfg).await?;
    check_upstream_built(&ctx, project, cfg, dag, &is_selected).await?;
    if let Some(dir) = output_root(project, cfg)?.local_path() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let name_width = dag
        .models()
        .iter()
        .filter(|m| is_selected(&m.name))
        .map(|m| m.name.len())
        .max()
        .unwrap_or(0);

    let root = output_root(project, cfg)?;
    let mut stats = Vec::new();
    // Unselected views that do not plan; an error only if a selected model reads one.
    let mut broken_views = BTreeMap::new();
    for stage in dag.stages() {
        let mut to_build = Vec::new();
        for model in stage {
            if is_selected(&model.name) {
                if let Some((dep, e)) = model
                    .deps
                    .iter()
                    .find_map(|d| broken_views.get(d).map(|e| (d, e)))
                {
                    bail!("model '{}' reads view '{dep}': {e:#}", model.name);
                }
            }
            if !model.has_output() {
                if !is_selected(&model.name) {
                    if let Err(e) = register_view(&ctx, model).await {
                        broken_views.insert(model.name.clone(), e);
                    }
                    continue;
                }
                if options.explain {
                    let plan = explain_model(&ctx, model).await?;
                    println!("── plan: {} ──\n{plan}", model.name);
                }
                let view_stats = build_view(&ctx, &root, model).await?;
                println!("{}", view_stats.line(name_width));
                stats.push(view_stats);
                continue;
            }
            let out = model_output(project, cfg, model)?;
            if is_selected(&model.name) {
                if options.explain {
                    let plan = explain_model(&ctx, model).await?;
                    println!("── plan: {} ──\n{plan}", model.name);
                }
                to_build.push((model.clone(), out));
            } else if out.exists(&ctx).await? {
                // Unselected: read its existing output.
                register_model(&ctx, model, &out).await?;
            }
        }
        let built = build_stage(&ctx, &root, to_build, options, name_width).await?;
        stats.extend(built);
    }
    // Stats in run order, whatever order the models finished in.
    let order = |name: &str| dag.models().iter().position(|m| m.name == name);
    stats.sort_by_key(|s| order(&s.name));
    println!("{}", summary(&stats, started.elapsed()));
    Ok(stats)
}

/// Plan a view's SQL and register it by name; it is read, not stored, so every
/// query sees the current rows of its inputs.
async fn register_view(ctx: &SessionContext, model: &Model) -> Result<()> {
    let df = ctx
        .sql(&model.sql)
        .await
        .with_context(|| format!("planning model '{}'", model.name))?;
    ctx.register_table(model.name.as_str(), df.into_view())
        .with_context(|| format!("registering view '{}'", model.name))?;
    Ok(())
}

/// Register a view and remove what the model wrote before it became one.
/// Nothing is removed if the view does not plan.
async fn build_view(ctx: &SessionContext, root: &Location, model: &Model) -> Result<ModelStats> {
    let t = Instant::now();
    register_view(ctx, model).await?;
    let name = &model.name;
    staging_output(root, name).remove(ctx).await?;
    root.join(name).remove(ctx).await?;
    let file = root.join(&format!("{name}.parquet"));
    file.remove(ctx).await?;
    Ok(ModelStats {
        name: name.clone(),
        location: file,
        rows_written: 0,
        total_rows: None,
        bytes: 0,
        elapsed: t.elapsed(),
        view: true,
    })
}

/// Build one stage's models, at most `options.max_jobs()` at a time, and
/// register each output as it finishes. After a failure the models already
/// running finish, nothing new starts, and the first error is returned.
async fn build_stage(
    ctx: &SessionContext,
    root: &Location,
    models: Vec<(Model, Location)>,
    options: &RunOptions<'_>,
    name_width: usize,
) -> Result<Vec<ModelStats>> {
    let mut pending = models.into_iter();
    let mut running = JoinSet::new();
    let mut stats = Vec::new();
    let mut failure: Option<anyhow::Error> = None;
    loop {
        while failure.is_none() && running.len() < options.max_jobs() {
            let Some((model, out)) = pending.next() else {
                break;
            };
            let (ctx, root, full_refresh) = (ctx.clone(), root.clone(), options.full_refresh);
            running.spawn(async move { build_model(&ctx, &root, model, out, full_refresh).await });
        }
        let Some(joined) = running.join_next().await else {
            break;
        };
        let finished = match joined.context("a model task panicked").and_then(|r| r) {
            Ok((model, model_stats)) => {
                println!("{}", model_stats.line(name_width));
                let registered = register_model(ctx, &model, &model_stats.location).await;
                stats.push(model_stats);
                registered
            }
            Err(e) => Err(e),
        };
        if let Err(e) = finished {
            failure.get_or_insert(e);
        }
    }
    match failure {
        Some(e) => Err(e),
        None => Ok(stats),
    }
}

/// Write one model and measure it.
async fn build_model(
    ctx: &SessionContext,
    root: &Location,
    model: Model,
    out: Location,
    full_refresh: bool,
) -> Result<(Model, ModelStats)> {
    let t = Instant::now();
    let written = write_model(ctx, root, &model, &out, full_refresh).await?;
    let (rows_written, total_rows) = match written {
        Written::Rebuilt(rows) => (rows, None),
        Written::Appended(rows) => (rows, Some(count_rows(ctx, &model, &out).await?)),
    };
    if !out.exists(ctx).await? {
        bail!("model '{}' produced no output", model.name);
    }
    let model_stats = ModelStats {
        name: model.name.clone(),
        location: out.clone(),
        rows_written,
        total_rows,
        bytes: out.size(ctx).await?,
        elapsed: t.elapsed(),
        view: false,
    };
    Ok((model, model_stats))
}

async fn count_rows(ctx: &SessionContext, model: &Model, out: &Location) -> Result<u64> {
    let rows = ctx
        .read_parquet(output_url(model, out), read_options(model))
        .await?
        .count()
        .await
        .with_context(|| format!("counting rows of model '{}'", model.name))?;
    Ok(rows as u64)
}

/// The indented physical plan of a model's SELECT.
async fn explain_model(ctx: &SessionContext, model: &Model) -> Result<String> {
    let plan = ctx
        .sql(&model.sql)
        .await
        .with_context(|| format!("planning model '{}'", model.name))?
        .create_physical_plan()
        .await
        .with_context(|| format!("building the physical plan of model '{}'", model.name))?;
    let text = displayable(plan.as_ref()).indent(true).to_string();
    Ok(text)
}

/// A model's physical plan, planned against sources and the model outputs
/// built so far (its inputs must exist).
pub async fn explain(project: &Path, cfg: &Config, dag: &Dag, name: &str) -> Result<String> {
    let model = dag
        .get(name)
        .with_context(|| format!("unknown model '{name}'"))?;
    let ctx = context_with_models(project, cfg, dag).await?;
    explain_model(&ctx, model).await
}

/// Fail before running anything if a selected model reads a model that will
/// not run and has no output yet.
async fn check_upstream_built(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    is_selected: &impl Fn(&str) -> bool,
) -> Result<()> {
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        for dep in model.deps.iter().filter(|d| !is_selected(d)) {
            let mut built = dag.get(dep).is_some();
            // A view is built when every table behind it is.
            for table in tables_behind(dag, dep).filter(|t| !is_selected(&t.name)) {
                built &= model_output(project, cfg, table)?.exists(ctx).await?;
            }
            if !built {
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

/// The models with an output that `name` reads: itself, or for a view the
/// tables and incremental models behind it, through other views.
fn tables_behind<'a>(dag: &'a Dag, name: &str) -> impl Iterator<Item = &'a Model> {
    let mut found = Vec::new();
    let mut seen = BTreeSet::new();
    let mut todo = vec![name.to_string()];
    while let Some(next) = todo.pop() {
        let Some(model) = dag.get(&next).filter(|_| seen.insert(next.clone())) else {
            continue;
        };
        if model.has_output() {
            found.push(model);
        } else {
            todo.extend(model.deps.iter().cloned());
        }
    }
    found.into_iter()
}

/// A context with every source and every model output built so far.
pub async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    let ctx = context(project, cfg).await?;
    for model in dag.models().iter().filter(|m| m.has_output()) {
        let out = model_output(project, cfg, model)?;
        if out.exists(&ctx).await? {
            register_model(&ctx, model, &out).await?;
        }
    }
    // A view that does not plan (an input is not built) stays unregistered, so
    // queries that do not name it still work.
    for model in dag.models().iter().filter(|m| !m.has_output()) {
        let _ = register_view(&ctx, model).await;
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
