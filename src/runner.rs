use crate::arrow_source;
use crate::checks::quote_ident;
use crate::cluster::{self, query_failure, Job};
use crate::config::{Compression, Config, MemoryLimit, OnSchemaChange, Source, SourceFormat};
use crate::dag::{Dag, Model, SortKey};
use crate::database;
use crate::excel;
use crate::location::{list_meta, register_object_stores, Location, Scheme};
use crate::lock;
use crate::output_types::{
    comparable, portable_type, portable_types, read_output, register_output,
};
use crate::partition_types;
use crate::publish;
use crate::remote_output::{self, listed_objects, Commits, Stop, Write};
use crate::report::{skipped_line, summary, ModelStats};
use crate::results::{ModelResult, ModelStatus};
use crate::row_cache::cache_rows;
use crate::settings::{Encoding, Every, Materialization, Tier};
use crate::sheet_source;
use crate::snapshot;
use crate::source_columns::{self, Folder};
use crate::state::{self, Inputs, State, StateFile};
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Date32Type, Int64Type, UInt64Type};
use datafusion::common::config::TableParquetOptions;
use datafusion::common::ScalarValue;
use datafusion::datasource::file_format::format_as_file_type;
use datafusion::datasource::file_format::options::ArrowReadOptions;
use datafusion::datasource::file_format::parquet::ParquetFormatFactory;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::DataFusionError;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SessionStateBuilder;
use datafusion::functions_aggregate::expr_fn::{count, max, sum};
use datafusion::logical_expr::{LogicalPlanBuilder, SortExpr};
use datafusion::parquet::arrow::ArrowSchemaConverter;
use datafusion::parquet::basic::Type as ParquetType;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{collect, displayable, ExecutionPlan};
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;

/// A SessionContext with object stores for every bucket in the config; no table
/// is registered yet.
pub(crate) fn base_context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    limited_base_context(project, cfg, None)
}

/// `base_context`, with a spilling memory pool of `limit` when one is given.
fn limited_base_context(
    project: &Path,
    cfg: &Config,
    limit: Option<&MemoryLimit>,
) -> Result<SessionContext> {
    let ctx = session_with(limit)?;
    let sources = source_locations(project, cfg)?;
    let root = output_root(project, cfg)?;
    register_object_stores(&ctx, sources.iter().map(|(_, l)| l).chain([&root]))?;
    Ok(ctx)
}

/// A SessionContext with no tables and no object stores registered.
pub(crate) fn session() -> Result<SessionContext> {
    session_with(None)
}

fn session_with(limit: Option<&MemoryLimit>) -> Result<SessionContext> {
    let runtime = runtime_builder(limit).build_arc()?;
    let mut config = SessionConfig::new();
    if let Some(limit) = limit {
        fit_to_limit(&mut config, limit, 1);
    }
    Ok(SessionContext::new_with_config_rt(config, runtime))
}

/// The memory one partition of an operator needs to spill rather than fail.
/// Measured on 10M rows: a DISTINCT, a window and a sort in one SELECT failed
/// with 64 MB per partition, and three such models at once with 128 MB each.
const PARTITION_BYTES: u64 = 256 << 20;

/// How many partitions each operator gets when `models` share a pool of
/// `limit`: one per `PARTITION_BYTES` of a model's share, at most `cpus`.
fn limited_partitions(limit: &MemoryLimit, models: usize, cpus: usize) -> usize {
    let share = limit.bytes / models.max(1) as u64;
    usize::try_from(share / PARTITION_BYTES).map_or(cpus, |n| n.clamp(1, cpus.max(1)))
}

/// Partitions of one operator each take an equal share of a fair pool and a
/// sort reserves 10 MB for its merge by default, so under a small pool many
/// partitions leave nothing for each other's merge and fail instead of
/// spilling. A small pool therefore gets one partition, which has all of it,
/// and the reservation is capped at a quarter of it.
fn fit_to_limit(config: &mut SessionConfig, limit: &MemoryLimit, models: usize) {
    let cpus = SessionConfig::new().target_partitions();
    let execution = &mut config.options_mut().execution;
    execution.target_partitions = limited_partitions(limit, models, cpus);
    let quarter = usize::try_from(limit.bytes / 4).unwrap_or(usize::MAX);
    execution.sort_spill_reservation_bytes = execution.sort_spill_reservation_bytes.min(quarter);
}

fn runtime_builder(limit: Option<&MemoryLimit>) -> RuntimeEnvBuilder {
    // DataFusion caches directory listings forever by default; pqflow appends
    // to model directories and re-reads them in the same session, so a cached
    // listing would hide the new files.
    let builder = RuntimeEnvBuilder::new()
        .with_cache_manager(CacheManagerConfig::default().with_list_files_cache_limit(0));
    match limit {
        // Not `with_memory_limit`: its pool never spills.
        Some(limit) => {
            let bytes = usize::try_from(limit.bytes).unwrap_or(usize::MAX);
            builder.with_memory_pool(Arc::new(FairSpillPool::new(bytes)))
        }
        None => builder,
    }
}

/// Where each source's files are; a source on a database server has none.
fn source_locations<'a>(project: &Path, cfg: &'a Config) -> Result<Vec<(&'a String, Location)>> {
    cfg.sources
        .iter()
        .filter(|(_, source)| !source.on_server())
        .map(|(name, source)| {
            let loc = Location::parse(project, &source.path)
                .with_context(|| format!("source '{name}'"))?;
            Ok((name, loc))
        })
        .collect()
}

/// A SessionContext with object stores for every bucket in the config and
/// all sources registered.
pub(crate) async fn context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    limited_context(project, cfg, None).await
}

async fn limited_context(
    project: &Path,
    cfg: &Config,
    limit: Option<&MemoryLimit>,
) -> Result<SessionContext> {
    let ctx = limited_base_context(project, cfg, limit)?;
    for (name, source) in cfg.sources.iter().filter(|(_, s)| s.on_server()) {
        register_source(&ctx, name, source, "", true)
            .await
            .with_context(|| format!("registering source '{name}'"))?;
    }
    for (name, loc) in source_locations(project, cfg)? {
        let source = &cfg.sources[name];
        if source.database.is_some() {
            register_source(&ctx, name, source, &loc.url(), true)
                .await
                .with_context(|| format!("registering source '{name}'"))?;
            continue;
        }
        if !loc
            .exists(&ctx)
            .await
            .with_context(|| format!("source '{name}'"))?
        {
            if loc.is_web() {
                bail!("source '{name}' not found at {loc}");
            }
            bail!("source '{name}' not found at {loc} (try `pqflow gen-data` first)");
        }
        let single_file = loc.is_file(&ctx).await?;
        register_source(&ctx, name, source, &loc.url(), single_file)
            .await
            .with_context(|| {
                if loc.is_web() {
                    format!("registering source '{name}' from {loc}")
                } else {
                    format!("registering source '{name}'")
                }
            })?;
    }
    Ok(ctx)
}

/// The compression `register_source` reads a source with. A single file, or a
/// source with a `compression` key, is read as configured. A CSV or JSON
/// folder without one is listed: its files must all be of one kind, else the
/// source is ambiguous and this fails naming one file of each kind.
pub(crate) async fn resolve_compression(
    ctx: &SessionContext,
    name: &str,
    source: &Source,
    url: &str,
    single_file: bool,
) -> datafusion::error::Result<Compression> {
    let configured = source.configured(single_file);
    let extension = match source.format {
        SourceFormat::Csv => ".csv",
        SourceFormat::Json => ".json",
        _ => return Ok(Compression::None),
    };
    if single_file || source.compression.is_some() {
        return Ok(configured);
    }
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let mut metas = list_meta(&store, table_url.prefix())
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
    metas.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    let mut kinds: Vec<(Compression, String)> = Vec::new();
    for meta in &metas {
        let file = meta.location.as_ref();
        let kind = Compression::ALL
            .into_iter()
            .find(|c| file.ends_with(&format!("{extension}{}", c.extension())));
        if let Some(kind) = kind.filter(|k| kinds.iter().all(|(seen, _)| seen != k)) {
            let relative = file
                .strip_prefix(table_url.prefix().as_ref())
                .unwrap_or(file)
                .trim_start_matches('/');
            kinds.push((kind, format!("{}/{relative}", url.trim_end_matches('/'))));
        }
    }
    match kinds.as_slice() {
        [] => Ok(Compression::None),
        [(kind, _)] => Ok(*kind),
        [(a, a_file), (b, b_file), ..] => Err(DataFusionError::Plan(format!(
            "source '{name}' holds files of more than one compression, such as {a_file} ({}) \
             and {b_file} ({}); set compression = \"none\", \"gzip\", \"bzip2\", \"xz\" or \
             \"zstd\" to read one kind",
            a.name(),
            b.name()
        ))),
    }
}

/// Register a source with the reader for its format. A directory reads only
/// the files with the format's own extension (and its compression's, see
/// `resolve_compression`); DataFusion applies that filter to a single file
/// too, so one is registered with no extension filter and is read whatever it
/// is called.
pub(crate) async fn register_source(
    ctx: &SessionContext,
    name: &str,
    source: &Source,
    url: &str,
    single_file: bool,
) -> datafusion::error::Result<()> {
    if let Some(database) = &source.database {
        return database::register(ctx, name, source, database, url).await;
    }
    if source.format == SourceFormat::Excel {
        return excel::register(ctx, name, source, url, single_file).await;
    }
    let compression = resolve_compression(ctx, name, source, url, single_file).await?;
    let suffix = compression.extension();
    let suffix_for = |default: &str| {
        if single_file {
            String::new()
        } else {
            format!("{default}{suffix}")
        }
    };
    match source.format {
        SourceFormat::Parquet => {
            let options = ParquetReadOptions::default().file_extension(if single_file {
                ""
            } else {
                ".parquet"
            });
            // Files that agree keep DataFusion's own schema. It refuses a column
            // whose type differs between files; those are widened or named.
            let Err(error) = ctx.register_parquet(name, url, options.clone()).await else {
                return Ok(());
            };
            if single_file {
                return Err(error);
            }
            match source_columns::folder_schema(ctx, name, source, url, compression).await? {
                Some(schema) => {
                    ctx.register_parquet(name, url, options.schema(&schema))
                        .await
                }
                None => Err(error),
            }
        }
        SourceFormat::Csv => {
            if !single_file {
                let folder =
                    source_columns::register_by_name(ctx, name, source, url, compression).await?;
                if matches!(folder, Folder::Registered) {
                    return Ok(());
                }
            }
            let extension = suffix_for(".csv");
            let options = CsvReadOptions::new()
                .has_header(source.has_header)
                .delimiter(source.delimiter)
                .file_compression_type(compression.to_file_compression())
                .file_extension(&extension);
            ctx.register_csv(name, url, options).await
        }
        SourceFormat::Json => {
            let extension = suffix_for(".json");
            let mut options = JsonReadOptions::default()
                .file_compression_type(compression.to_file_compression())
                .file_extension(&extension);
            // Always: DataFusion infers from the first 1,000 rows of the whole
            // folder, so it can miss a later file's types and columns.
            let schema = match single_file {
                true => None,
                false => source_columns::folder_schema(ctx, name, source, url, compression).await?,
            };
            if let Some(schema) = &schema {
                options = options.schema(schema);
            }
            ctx.register_json(name, url, options).await
        }
        SourceFormat::Arrow => {
            if url.starts_with(&Scheme::Azure.store_url("")) {
                arrow_source::read_files_whole(ctx);
            }
            let schema = if single_file {
                Some(Arc::unwrap_or_clone(arrow_source::of_file(ctx, url).await?))
            } else {
                match source_columns::register_by_name(ctx, name, source, url, compression).await? {
                    Folder::Registered => return Ok(()),
                    Folder::OneTable(schema) => schema,
                }
            };
            let options = ArrowReadOptions {
                schema: schema.as_ref(),
                file_extension: if single_file { "" } else { ".arrow" },
                ..Default::default()
            };
            ctx.register_arrow(name, url, options).await
        }
        SourceFormat::Excel => unreachable!("registered above"),
    }
}

pub(crate) fn output_root(project: &Path, cfg: &Config) -> Result<Location> {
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
pub(crate) fn staging_output(root: &Location, name: &str) -> Location {
    root.join(&format!(".{name}.staging"))
}

/// A finished rebuild replaces the previous output, so stale partitions are
/// never read. The staged output is moved to `out`, then the other layout
/// (`<name>.parquet` or `<name>/`) is removed, so a layout switch leaves no
/// second copy. Touches only those two paths.
pub(crate) async fn swap_in(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
    staging: &Location,
    out: &Location,
) -> Result<()> {
    swap_layout(
        ctx,
        root,
        &model.name,
        model.writes_directory(),
        staging,
        out,
    )
    .await
}

/// `swap_in` for a named output in the given layout: a directory when
/// `directory`, a `.parquet` file otherwise. `out` is the path of that layout.
pub(crate) async fn swap_layout(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    directory: bool,
    staging: &Location,
    out: &Location,
) -> Result<()> {
    // Nothing is staged when the query returned no rows in a directory layout.
    if staging.exists(ctx).await? {
        staging.rename_to(ctx, out).await?;
    } else {
        out.remove(ctx).await?;
    }
    if directory {
        root.join(&format!("{name}.parquet")).remove(ctx).await
    } else {
        root.join(name).remove(ctx).await
    }
}

/// What a model run wrote.
enum Written {
    Rebuilt(u64),
    Appended(u64),
    /// A lookback run: rows written, partitions changed, partitions in the output.
    Rewrote {
        rows: u64,
        rewrote: u64,
        partitions: u64,
    },
    /// A refresh run: rows written, partitions checked and changed, partitions
    /// in the output, and when each partition was last refreshed.
    Refreshed {
        rows: u64,
        checked: u64,
        rewrote: u64,
        partitions: u64,
        refreshed: BTreeMap<String, i64>,
        /// The output had files before this run.
        had_output: bool,
    },
}

/// What a refresh model's run needs besides its definition.
#[derive(Debug, Clone)]
struct RefreshRun {
    /// Unix seconds, read once per run.
    now: i64,
    include_frozen: bool,
    /// `--full-refresh`: every partition that is not frozen is due.
    full_refresh: bool,
    /// When each partition (by date text) was last refreshed.
    last: BTreeMap<String, i64>,
    /// Where the write path keeps the plans it executes, for `--analyze`.
    plans: Plans,
    /// Variable values changed: an incremental model is rebuilt whole.
    restart: bool,
}

impl RefreshRun {
    /// Whether the partition `day` is rebuilt this run, given the newest
    /// partition date of the output. A partition's age is `newest - day`; it
    /// belongs to the first tier that reaches it, and is frozen beyond the
    /// last. A date newer than `newest` is new, which is always due.
    fn is_due(&self, tiers: &[Tier], newest: Day, day: Day) -> bool {
        let age = i64::from(newest) - i64::from(day);
        if age < 0 {
            return true;
        }
        let Some(tier) = tiers.iter().find(|t| i64::from(t.within_days) >= age) else {
            return self.include_frozen;
        };
        let Some(last) = self.last.get(&day_text(day)) else {
            return true;
        };
        match tier.every {
            Every::Run => true,
            Every::Days(days) => {
                self.full_refresh
                    || self.now.saturating_sub(*last) >= i64::from(days) * SECONDS_PER_DAY
            }
        }
    }
}

const SECONDS_PER_DAY: i64 = 86_400;

/// Where a model's rows go. `write` is set for a directory output in remote
/// storage, which is read and replaced by its object list.
struct Target<'a> {
    out: &'a Location,
    staging: &'a Location,
    write: Option<Write<'a>>,
}

impl Target<'_> {
    /// The output's recorded objects before the write.
    fn listed(&self) -> Option<&[String]> {
        self.write.as_ref().map(Write::list)
    }
}

/// How a model's output is replaced this run: the snapshots it keeps and, for
/// a directory in remote storage, the run state that records its objects.
#[derive(Clone)]
struct ReplaceRun {
    root: Location,
    run_id: String,
    keep: u32,
    commits: Commits,
    /// A test's crash (`RunOptions::stop`).
    stop: Option<Stop>,
}

async fn write_model(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    full_refresh: bool,
    refresh: &RefreshRun,
    replace: &ReplaceRun,
    job: Option<&Job>,
) -> Result<Written> {
    let plans = &refresh.plans;
    let (name, root) = (&model.name, &replace.root);
    let staging = staging_output(root, name);
    // Left behind by a run that was interrupted.
    staging.remove(ctx).await?;
    let write = if out.scheme().is_some() && model.writes_directory() {
        let (run_id, commits) = (&replace.run_id, &replace.commits);
        Some(Write::begin(ctx, model, out, &staging, run_id, commits, replace.stop).await?)
    } else {
        None
    };
    let target = Target {
        out,
        staging: &staging,
        write,
    };
    let listed = target.listed();
    let df = match job {
        Some(job) => ctx.read_table(job.rows().await?)?,
        None => vars::bind(
            ctx.sql(&model.sql)
                .await
                .with_context(|| format!("planning model '{name}'"))?,
            model,
        )?,
    };
    check_columns(model, &df)?;
    check_bloom_columns(model, &df)?;
    check_parquet_columns(model, &df)?;

    let incremental = matches!(model.materialization, Materialization::Incremental { .. });
    let has_output = incremental && has_data(ctx, out, listed).await?;
    // A refresh model is never rebuilt as a whole once it has an output.
    if let (true, Some(tiers)) = (has_output, &model.refresh) {
        check_append_schema(ctx, model, out, &df, listed).await?;
        return refresh_partitions(ctx, model, df, &target, tiers, refresh).await;
    }
    let existing = has_output && !full_refresh;
    // A merge rewrites the whole output, so it is not an append.
    let append = existing && model.unique_key.is_empty();
    if let (true, Some(days)) = (append, model.lookback_days) {
        check_append_schema(ctx, model, out, &df, listed).await?;
        return rewrite_window(ctx, model, df, &target, days, plans).await;
    }
    let df = match &model.materialization {
        Materialization::Incremental { updated_at } if !model.unique_key.is_empty() => {
            merged_rows(ctx, model, df, &target, updated_at, existing, plans).await?
        }
        Materialization::Incremental { updated_at } if append => {
            let watermark = max_value(ctx, model, out, updated_at, listed).await?;
            check_append_schema(ctx, model, out, &df, listed).await?;
            df.filter(newer_than(updated_at, watermark, false))?
        }
        _ => {
            if let Some(setting) = date_setting(model) {
                check_no_null_days(&df, model, setting).await?;
            }
            df
        }
    };

    let rows = match write_staged(df, model, &staging, plans, "write").await {
        Ok(rows) => rows,
        Err(e) => {
            let e = e.context(format!("writing model '{name}'"));
            return Err(match staging.remove(ctx).await {
                Ok(()) => e,
                Err(cleanup) => e.context(format!("and could not remove {staging}: {cleanup:#}")),
            });
        }
    };
    if let (true, Some(write)) = (append, &target.write) {
        write.commit(|_| false).await?;
    } else if append {
        staging.move_into(ctx, out).await?;
    } else if let Err(e) = match &target.write {
        Some(write) => write.replace(root).await,
        None => {
            snapshot::replace(
                ctx,
                root,
                name,
                model.writes_directory(),
                &staging,
                (&replace.run_id, replace.keep),
            )
            .await
        }
    } {
        // A stop is a test's crash: nothing is cleaned up after it.
        if remote_output::is_stop(&e) {
            return Err(e);
        }
        let e = e.context(format!("replacing the output of model '{name}'"));
        return Err(match staging.remove(ctx).await {
            Ok(()) => e,
            Err(cleanup) => e.context(format!("and could not remove {staging}: {cleanup:#}")),
        });
    }
    if model.refresh.is_some() {
        // The first run: every partition written is new, so checked and rewritten.
        let listed = replace.commits.list(name).await;
        let listed = listed.as_deref();
        let days = match has_data(ctx, out, listed).await? {
            true => existing_days(ctx, model, out, listed).await?,
            false => BTreeSet::new(),
        };
        let partitions = days.len() as u64;
        return Ok(Written::Refreshed {
            rows,
            checked: partitions,
            rewrote: partitions,
            partitions,
            refreshed: days.iter().map(|d| (day_text(*d), refresh.now)).collect(),
            had_output: false,
        });
    }
    Ok(if append {
        Written::Appended(rows)
    } else {
        Written::Rebuilt(rows)
    })
}

/// Name of the column that ranks the rows of one key by `updated_at`; it is
/// never written.
const RANK_COLUMN: &str = "__pqflow_rank";

/// The rows of `column` past `watermark`, the largest value in the output
/// (`inclusive` keeps the rows at it). A NULL watermark means the output has
/// no timestamps yet, so any non-NULL one is new.
pub(crate) fn newer_than(column: &str, watermark: ScalarValue, inclusive: bool) -> Expr {
    let column = ident(column);
    match (watermark.is_null(), inclusive) {
        (true, _) => column.is_not_null(),
        (false, true) => column.gt_eq(lit(watermark)),
        (false, false) => column.gt(lit(watermark)),
    }
}

/// The rows of a `unique_key` model's whole new output. With an `existing`
/// output, the SELECT's rows at or after its watermark replace the existing
/// rows that share their key. Without one (first run, `--full-refresh`,
/// changed variables) the whole SELECT is used. Among the SELECT's rows the
/// newest `updated_at` of a key wins; identical rows count once.
async fn merged_rows(
    ctx: &SessionContext,
    model: &Model,
    df: DataFrame,
    target: &Target<'_>,
    updated_at: &str,
    existing: bool,
    plans: &Plans,
) -> Result<DataFrame> {
    let name = &model.name;
    let (out, listed) = (target.out, target.listed());
    if df.schema().has_column_with_unqualified_name(RANK_COLUMN) {
        bail!("model '{name}' has a column named '{RANK_COLUMN}', which unique_key uses");
    }
    let df = if existing {
        let watermark = max_value(ctx, model, out, updated_at, listed).await?;
        check_append_schema(ctx, model, out, &df, listed).await?;
        df.filter(newer_than(updated_at, watermark, true))?
    } else {
        df
    };
    let rows = cache_rows(df, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    let latest = latest_per_key(model, rows, updated_at).await?;
    let merged = if existing {
        let kept = existing_rows_without(ctx, model, out, &latest, listed).await?;
        kept.union(latest)?
    } else {
        latest
    };
    // A union has several partitions, which DataFusion would write as one
    // file each; so would a first build's.
    if model.partition_by.is_empty() {
        return one_writer(merged);
    }
    Ok(merged)
}

/// `rows` with one row per key: the newest `updated_at` wins and identical
/// rows count once. Fails on a NULL key, or on different rows that share a
/// key and its newest `updated_at`.
async fn latest_per_key(model: &Model, rows: DataFrame, updated_at: &str) -> Result<DataFrame> {
    let name = &model.name;
    let keys = &model.unique_key;
    let key_list = keys.join(", ");
    let null_key = keys
        .iter()
        .fold(lit(false), |any, key| any.or(ident(key).is_null()));
    if rows.clone().filter(null_key)?.count().await? > 0 {
        bail!(
            "model '{name}' has rows with a NULL in unique_key ({key_list}); keys cannot be NULL"
        );
    }

    let rank = rows.parse_sql_expr(&format!(
        "RANK() OVER (PARTITION BY {} ORDER BY {} DESC NULLS LAST)",
        keys.iter()
            .map(|k| quote_ident(k))
            .collect::<Vec<_>>()
            .join(", "),
        quote_ident(updated_at)
    ))?;
    let latest = rows
        .distinct()?
        .with_column(RANK_COLUMN, rank)?
        .filter(ident(RANK_COLUMN).eq(lit(1u64)))?;
    let tied = latest
        .clone()
        .aggregate(
            keys.iter().map(ident).collect(),
            vec![count(lit(1)).alias("n")],
        )?
        .filter(ident("n").gt(lit(1i64)))?
        .count()
        .await?;
    if tied > 0 {
        bail!(
            "model '{name}' has different rows with the same unique_key ({key_list}) and the \
             same newest {updated_at}; it cannot tell which one wins"
        );
    }
    Ok(latest.drop_columns(&[RANK_COLUMN])?)
}

/// The rows of the existing output whose key is not in `latest`, in `latest`'s
/// columns and types: a column added by `append_new_columns` is missing (NULL),
/// text reads back as a view type, and a partition column written before
/// `partition_types` reads back as text.
async fn existing_rows_without(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    latest: &DataFrame,
    listed: Option<&[String]>,
) -> Result<DataFrame> {
    let old = read_model(ctx, model, out, listed)
        .await
        .with_context(|| format!("reading the output of model '{}'", model.name))?;
    let aligned = latest
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let data_type = field.data_type().clone();
            let value = match old.schema().field_with_name(None, field.name()) {
                Ok(_) => cast(ident(field.name()), data_type),
                Err(_) => cast(lit(ScalarValue::Null), data_type),
            };
            value.alias(field.name())
        })
        .collect::<Vec<Expr>>();
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    // The left side goes into the join's hash table, which can't spill: the new
    // keys, not the whole output.
    Ok(latest.clone().select_columns(&keys)?.join(
        old.select(aligned)?,
        JoinType::RightAnti,
        &keys,
        &keys,
        None,
    )?)
}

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

    fn take(&self) -> Blocks {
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
/// `df` to `url`, with `single_file_output` set only when given.
async fn copy_parquet(
    df: DataFrame,
    url: &str,
    single_file: Option<bool>,
    partition_by: Vec<String>,
    parquet: TableParquetOptions,
    plans: &Plans,
    label: &str,
) -> Result<u64> {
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
    Ok(written_rows(&batches))
}

/// Name of the column that numbers the files of a chunked write; it is never
/// written.
const CHUNK_COLUMN: &str = "__pqflow_chunk";

/// Write `df` under `staging` and return the rows written: one file (a table),
/// or the model's `partition_by` layout. With `target_rows_per_file`, the
/// rows are numbered within each partition and written one chunk of that many
/// rows per pass, because DataFusion has no per-file row cap for partitioned
/// writes. Each pass adds its own files to `staging`. The executed plans go
/// to `plans`, an unchunked write under `label`.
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
    let session = df.clone().into_parts().0;
    let sort = sort_exprs(model);
    let df = sorted(df, &sort)?;
    // DataFusion spreads an unpartitioned write over several files; one writer
    // keeps each file's rows in order.
    let df = if sort.is_empty() || !model.partition_by.is_empty() {
        df
    } else {
        one_writer(df)?
    };
    let mut parquet = model
        .parquet
        .options(&session.default_table_options().parquet);
    partition_types::record(&mut parquet, model, df.schema())?;
    let layout = || {
        if model.partition_by.is_empty() {
            (Some(!model.writes_directory()), Vec::new())
        } else {
            (None, model.partition_by.clone())
        }
    };
    let Some(target) = model.target_rows_per_file else {
        let (single, partition_by) = layout();
        return copy_parquet(df, &url, single, partition_by, parquet, plans, label).await;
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
        // An empty unpartitioned output still gets one (empty) file, so
        // models that read it can run. A directory write of no rows creates
        // no file, so the file is written by name.
        if model.partition_by.is_empty() {
            let file = format!("{url}empty.parquet");
            return copy_parquet(df, &file, Some(true), Vec::new(), parquet, plans, label).await;
        }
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
        rows += copy_parquet(
            pass,
            &url,
            single,
            partition_by,
            parquet.clone(),
            plans,
            &pass_label,
        )
        .await?;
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

/// The setting that makes a model's one partition column a date, if any.
fn date_setting(model: &Model) -> Option<&'static str> {
    match (model.lookback_days, &model.refresh) {
        (Some(_), _) => Some("lookback"),
        (None, Some(_)) => Some("refresh"),
        (None, None) => None,
    }
}

/// Bloom filter columns must be columns of the output, so not a partition column.
fn check_bloom_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let Some(columns) = &model.parquet.bloom_filter_columns else {
        return Ok(());
    };
    for c in columns {
        if model.partition_by.contains(c) {
            bail!(
                "model '{}' sets bloom_filter_columns '{c}', which is a partition_by column and \
                 is not written to the files",
                model.name
            );
        }
        if df.schema().field_with_unqualified_name(c).is_err() {
            bail!(
                "model '{}' sets bloom_filter_columns '{c}', which is not one of its columns",
                model.name
            );
        }
    }
    Ok(())
}

/// Encoded columns must be flat columns of the output whose Parquet type
/// takes the encoding.
fn check_parquet_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let Some(encodings) = &model.parquet.encodings else {
        return Ok(());
    };
    let name = &model.name;
    let schema = df.schema().as_arrow();
    let descriptor = ArrowSchemaConverter::new()
        .convert(schema)
        .with_context(|| format!("model '{name}': converting its columns to Parquet types"))?;
    let types = descriptor.root_schema().get_fields();
    for (column, encoding) in encodings {
        if model.partition_by.contains(column) {
            bail!(
                "model '{name}' sets encodings for '{column}', which is a partition_by column \
                 and is not written to the files"
            );
        }
        let Ok(index) = schema.index_of(column) else {
            bail!("model '{name}' sets encodings for '{column}', which is not one of its columns");
        };
        if schema.field(index).data_type().is_nested() {
            bail!(
                "model '{name}' sets encodings for '{column}', which is a nested column; \
                 encodings apply to flat columns only"
            );
        }
        let physical = types[index].get_physical_type();
        let allowed: &[ParquetType] = match encoding {
            Encoding::Plain => &ALL_PARQUET_TYPES,
            Encoding::Dictionary => &ALL_PARQUET_TYPES[1..],
            Encoding::DeltaBinaryPacked => &[ParquetType::INT32, ParquetType::INT64],
            Encoding::DeltaLengthByteArray => &[ParquetType::BYTE_ARRAY],
            Encoding::DeltaByteArray => {
                &[ParquetType::BYTE_ARRAY, ParquetType::FIXED_LEN_BYTE_ARRAY]
            }
            Encoding::ByteStreamSplit => &[
                ParquetType::FLOAT,
                ParquetType::DOUBLE,
                ParquetType::INT32,
                ParquetType::INT64,
                ParquetType::FIXED_LEN_BYTE_ARRAY,
            ],
        };
        if !allowed.contains(&physical) {
            let list: Vec<String> = allowed.iter().map(|t| t.to_string()).collect();
            bail!(
                "model '{name}' sets encoding '{}' for '{column}', a {physical} column; that \
                 encoding supports {}",
                encoding.name(),
                list.join(", ")
            );
        }
    }
    Ok(())
}

/// Parquet physical types, BOOLEAN first: it is the one a dictionary can't hold.
const ALL_PARQUET_TYPES: [ParquetType; 8] = [
    ParquetType::BOOLEAN,
    ParquetType::INT32,
    ParquetType::INT64,
    ParquetType::INT96,
    ParquetType::FLOAT,
    ParquetType::DOUBLE,
    ParquetType::BYTE_ARRAY,
    ParquetType::FIXED_LEN_BYTE_ARRAY,
];

/// Partition and watermark columns must be among the model's columns.
fn check_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let columns: Vec<&str> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let missing = |c: &String| !columns.contains(&c.as_str());
    let not_a_column = |verb: &str, c: &str| {
        anyhow::anyhow!(
            "model '{}' {verb} '{c}', which is not one of its columns ({})",
            model.name,
            columns.join(", ")
        )
    };
    if let Some(k) = model.sort_by.iter().find(|k| missing(&k.column)) {
        return Err(not_a_column("sorts by", &k.column));
    }
    if let Some(c) = model.partition_by.iter().find(|c| missing(c)) {
        return Err(not_a_column("partitions by", c));
    }
    if let Some(c) = model.unique_key.iter().find(|c| missing(c)) {
        return Err(not_a_column("uses unique_key", c));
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
    if let Some(setting) = date_setting(model) {
        let [column] = model.partition_by.as_slice() else {
            bail!(
                "model '{}' sets {setting}, which needs exactly one partition_by column, got {}",
                model.name,
                model.partition_by.len()
            );
        };
        let field = df.schema().field_with_unqualified_name(column)?;
        if field.data_type() != &DataType::Date32 {
            bail!(
                "model '{}' sets {setting}, but partition column '{column}' is {}, not a date \
                 (Date32)",
                model.name,
                field.data_type()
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
    listed: Option<&[String]>,
) -> Result<ScalarValue> {
    let batches = read_model(ctx, model, out, listed)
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

/// A date partition value: days since the epoch, as in Arrow's `Date32`.
type Day = i32;

/// What a lookback run did to one changed partition.
enum Partition {
    Removed,
    Replaced(u64),
}

/// The SELECT's rows inside a lookback window, computed once, and the
/// partitions of the output before the run.
struct Window<'a> {
    ctx: &'a SessionContext,
    model: &'a Model,
    out: &'a Location,
    staging: &'a Location,
    /// The SELECT's rows dated inside the window (and any with a NULL date).
    rows: DataFrame,
    existing: BTreeSet<Day>,
    produced: BTreeSet<Day>,
    plans: &'a Plans,
    /// The output before the run.
    output: DataFrame,
    /// In remote storage: the write that replaces every changed partition at
    /// once at the end.
    remote: Option<&'a Write<'a>>,
}

/// A lookback run: run the SELECT once, then for every date partition from
/// `newest - days` on replace the ones whose rows changed. Older partitions and rows are left alone.
async fn rewrite_window(
    ctx: &SessionContext,
    model: &Model,
    df: DataFrame,
    target: &Target<'_>,
    days: u32,
    plans: &Plans,
) -> Result<Written> {
    let name = &model.name;
    let column = &model.partition_by[0];
    let (out, listed) = (target.out, target.listed());
    let existing = existing_days(ctx, model, out, listed).await?;
    let start = existing
        .last()
        .map_or(Day::MIN, |newest| newest.saturating_sub(days as Day));
    let in_window = ident(column).gt_eq(lit(ScalarValue::Date32(Some(start))));
    let rows = cache_rows(df.filter(in_window.or(ident(column).is_null()))?, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_no_null_days(&rows, model, "lookback").await?;
    let produced = distinct_days(rows.clone().select(vec![ident(column)])?).await?;

    let window_days: BTreeSet<Day> = existing
        .iter()
        .filter(|day| **day >= start)
        .chain(&produced)
        .copied()
        .collect();
    let window = Window {
        ctx,
        model,
        out,
        staging: target.staging,
        rows,
        existing,
        produced,
        plans,
        output: read_model(ctx, model, out, listed).await?,
        remote: target.write.as_ref(),
    };
    let (rows, rewrote, existing) = window.rewrite_days(window_days).await?;
    Ok(Written::Rewrote {
        rows,
        rewrote,
        partitions: existing.len() as u64,
    })
}

/// A refresh run: the partitions that are due (see `RefreshRun::is_due`) are
/// compared with the SELECT's rows for them and replaced when they differ.
/// Partitions that are not due are not read, and the SELECT's rows for them
/// are ignored; so are rows for days no tier reaches, unless frozen
/// partitions are included.
async fn refresh_partitions(
    ctx: &SessionContext,
    model: &Model,
    df: DataFrame,
    target: &Target<'_>,
    tiers: &[Tier],
    refresh: &RefreshRun,
) -> Result<Written> {
    let plans = &refresh.plans;
    let name = &model.name;
    let column = &model.partition_by[0];
    let (out, listed) = (target.out, target.listed());
    let existing = existing_days(ctx, model, out, listed).await?;
    let (due_existing, not_due): (BTreeSet<Day>, Vec<Day>) = match existing.last() {
        Some(newest) => {
            let due = |day: &Day| refresh.is_due(tiers, *newest, *day);
            let (due, not_due): (Vec<Day>, Vec<Day>) = existing.iter().partition(|d| due(d));
            (due.into_iter().collect(), not_due)
        }
        None => (BTreeSet::new(), Vec::new()),
    };
    // Days the output lacks are due unless they are older than the last tier.
    let reach = match (existing.last(), refresh.include_frozen) {
        (Some(newest), false) => {
            let last = tiers.last().map_or(0, |t| t.within_days);
            Some(newest.saturating_sub(last as Day))
        }
        _ => None,
    };
    let date = |day: Day| lit(ScalarValue::Date32(Some(day)));
    let mut wanted = lit(true);
    if !not_due.is_empty() {
        wanted = ident(column).in_list(not_due.iter().map(|d| date(*d)).collect(), true);
    }
    if let Some(reach) = reach {
        wanted = wanted.and(ident(column).gt_eq(date(reach)));
    }
    let rows = cache_rows(df.filter(wanted.or(ident(column).is_null()))?, plans)
        .await
        .with_context(|| format!("running model '{name}'"))?;
    check_no_null_days(&rows, model, "refresh").await?;
    let produced = distinct_days(rows.clone().select(vec![ident(column)])?).await?;

    let due: BTreeSet<Day> = due_existing.iter().chain(&produced).copied().collect();
    let window = Window {
        ctx,
        model,
        out,
        staging: target.staging,
        rows,
        existing,
        produced,
        plans,
        output: read_model(ctx, model, out, listed).await?,
        remote: target.write.as_ref(),
    };
    let (rows, rewrote, existing) = window.rewrite_days(due.clone()).await?;
    // Every due partition that is still there was just checked; the others
    // keep their times, and removed ones lose theirs.
    let mut refreshed = refresh.last.clone();
    refreshed.extend(
        due.intersection(&existing)
            .map(|d| (day_text(*d), refresh.now)),
    );
    let kept: BTreeSet<String> = existing.iter().map(|d| day_text(*d)).collect();
    refreshed.retain(|day, _| kept.contains(day));
    Ok(Written::Refreshed {
        rows,
        checked: due.len() as u64,
        rewrote,
        partitions: existing.len() as u64,
        refreshed,
        had_output: true,
    })
}

/// The distinct dates of a date-partitioned output's partitions.
async fn existing_days(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<BTreeSet<Day>> {
    let column = &model.partition_by[0];
    // An output from before `partition_types` has its dates as text.
    distinct_days(
        read_model(ctx, model, out, listed)
            .await?
            .select(vec![cast(ident(column), DataType::Date32)])?,
    )
    .await
    .with_context(|| format!("reading the partitions of model '{}'", model.name))
}

impl Window<'_> {
    /// Rewrite each of `days`; returns the rows written, the partitions
    /// changed and the partitions the output has afterwards.
    async fn rewrite_days(&self, days: BTreeSet<Day>) -> Result<(u64, u64, BTreeSet<Day>)> {
        let (name, column) = (&self.model.name, &self.model.partition_by[0]);
        let unchanged = self
            .unchanged_days(&days)
            .await
            .with_context(|| format!("comparing the partitions of model '{name}'"))?;
        let mut existing = self.existing.clone();
        let (mut rows_written, mut rewrote) = (0, 0);
        let mut changed = Vec::new();
        for day in days.difference(&unchanged).copied() {
            let partition = self.rewrite_partition(day).await.with_context(|| {
                format!(
                    "rewriting partition {column}={} of model '{name}'",
                    day_text(day)
                )
            })?;
            match partition {
                Partition::Removed => {
                    existing.remove(&day);
                    changed.push(format!("{column}={}/", day_text(day)));
                    rewrote += 1;
                }
                Partition::Replaced(written) => {
                    existing.insert(day);
                    changed.push(format!("{column}={}/", day_text(day)));
                    rows_written += written;
                    rewrote += 1;
                }
            }
        }
        if let Some(write) = self.remote {
            let replaced = |path: &str| changed.iter().any(|dir| path.starts_with(dir));
            write.commit(replaced).await?;
        }
        Ok((rows_written, rewrote, existing))
    }

    /// The `days` whose rows in the output are the ones the SELECT returned,
    /// in any order. One query compares them all: grouping by every column, a
    /// row counts +1 where the SELECT returned it and -1 where the output has
    /// it, so a day has changed when any of its rows doesn't add up to 0.
    async fn unchanged_days(&self, days: &BTreeSet<Day>) -> Result<BTreeSet<Day>> {
        let column = &self.model.partition_by[0];
        let both: BTreeSet<Day> = days
            .iter()
            .filter(|day| self.existing.contains(day) && self.produced.contains(day))
            .copied()
            .collect();
        let new = portable_types(self.rows.clone())?;
        let old = self.output.schema();
        // Every partition is rewritten for a column the output doesn't have
        // yet, even if it is all NULL: models that read the output expect it.
        let added = new
            .schema()
            .fields()
            .iter()
            .any(|f| !old.has_column_with_unqualified_name(f.name()));
        if both.is_empty() || added {
            return Ok(BTreeSet::new());
        }

        // Numbered names, so no column of the model can clash with `n`.
        let (mut new_columns, mut old_columns, mut keys) = (Vec::new(), Vec::new(), Vec::new());
        let mut day_key = String::new();
        for (i, field) in new.schema().fields().iter().enumerate() {
            let key = format!("c{i}");
            if field.name() == column {
                day_key.clone_from(&key);
            }
            new_columns.push(ident(field.name()).alias(&key));
            old_columns.push(cast(ident(field.name()), field.data_type().clone()).alias(&key));
            keys.push(ident(key));
        }
        new_columns.push(lit(1i64).alias("n"));
        old_columns.push(lit(-1i64).alias("n"));
        let dates = both.iter().map(|d| lit(ScalarValue::Date32(Some(*d))));
        // Compared in the type the partition column reads back as, so the scan
        // skips the other partitions.
        let stored = old.field_with_unqualified_name(column)?.data_type();
        let stored_days = both.iter().map(|d| match stored {
            DataType::Date32 => lit(ScalarValue::Date32(Some(*d))),
            _ => lit(day_text(*d)),
        });
        let new = new
            .filter(ident(column).in_list(dates.collect(), false))?
            .select(new_columns)?;
        let old = self
            .output
            .clone()
            .filter(ident(column).in_list(stored_days.collect(), false))?
            .select(old_columns)?;
        let changed = new
            .union(old)?
            .aggregate(keys, vec![sum(ident("n")).alias("n")])?
            .filter(ident("n").not_eq(lit(0i64)))?
            .select(vec![ident(day_key)])?;
        let changed = distinct_days(changed).await?;
        Ok(both.difference(&changed).copied().collect())
    }

    /// Replace one partition with the SELECT's rows for that day. The new
    /// files are staged and moved in before the old ones are deleted, so a
    /// failed write leaves the old partition as it was. In remote storage they
    /// are only staged.
    async fn rewrite_partition(&self, day: Day) -> Result<Partition> {
        let (ctx, model, out) = (self.ctx, self.model, self.out);
        let column = &model.partition_by[0];
        let dir = out.join(&format!("{column}={}", day_text(day)));
        if !self.produced.contains(&day) {
            if self.remote.is_none() {
                dir.remove(ctx).await?;
            }
            return Ok(Partition::Removed);
        }
        let rows = self
            .rows
            .clone()
            .filter(ident(column).eq(lit(ScalarValue::Date32(Some(day)))))?;
        let old_files = match self.remote {
            Some(_) => Vec::new(),
            None => dir.files(ctx).await?,
        };
        let staged = async {
            let label = format!("partition {column}={}", day_text(day));
            let written = write_staged(rows, model, self.staging, self.plans, &label).await?;
            if self.remote.is_none() {
                self.staging.move_into(ctx, out).await?;
            }
            Ok::<_, anyhow::Error>(written)
        }
        .await;
        let written = match staged {
            Ok(written) => written,
            Err(e) => {
                return Err(match self.staging.remove(ctx).await {
                    Ok(()) => e,
                    Err(c) => e.context(format!("and could not remove {}: {c:#}", self.staging)),
                })
            }
        };
        for file in &old_files {
            file.remove(ctx).await?;
        }
        Ok(Partition::Replaced(written))
    }
}

/// A lookback or refresh model's partition column must be a date in every row.
async fn check_no_null_days(df: &DataFrame, model: &Model, setting: &str) -> Result<()> {
    let (name, column) = (&model.name, &model.partition_by[0]);
    let nulls = df
        .clone()
        .filter(ident(column).is_null())?
        .limit(0, Some(1))?
        .count()
        .await
        .with_context(|| format!("reading the {column} values of model '{name}'"))?;
    if nulls > 0 {
        bail!("model '{name}' produced a NULL {column}, but {setting} needs a date in every row");
    }
    Ok(())
}

/// The distinct non-NULL dates in a single date column.
async fn distinct_days(df: DataFrame) -> Result<BTreeSet<Day>> {
    let mut days = BTreeSet::new();
    for batch in df.distinct()?.collect().await? {
        days.extend(
            batch
                .column(0)
                .as_primitive::<Date32Type>()
                .iter()
                .flatten(),
        );
    }
    Ok(days)
}

/// `2026-01-31`, the text of a partition directory name.
fn day_text(day: Day) -> String {
    Date32Type::to_naive_date_opt(day).map_or_else(|| day.to_string(), |d| d.to_string())
}

/// An append must not change the output's columns: names and types must match
/// (order and nullability do not matter). A partition column stored as text,
/// as outputs from before `partition_types` have it, may take another type when
/// every partition reads as a value of it.
async fn check_append_schema(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    new: &DataFrame,
    listed: Option<&[String]>,
) -> Result<()> {
    let existing = read_model(ctx, model, out, listed)
        .await
        .with_context(|| format!("reading the schema of model '{}'", model.name))?;
    let mut problems = Vec::new();
    for field in new.schema().fields() {
        match existing.schema().field_with_name(None, field.name()) {
            Err(_) if model.on_schema_change == OnSchemaChange::AppendNewColumns => {}
            Err(_) => problems.push(format!(
                "column '{}' is not in the existing output",
                field.name()
            )),
            Ok(old)
                if comparable(old.data_type()) != comparable(&portable_type(field.data_type()))
                    && !(model.partition_by.contains(field.name())
                        && old.data_type() == &DataType::Utf8
                        && all_read_as(&existing, field.name(), field.data_type()).await?) =>
            {
                problems.push(format!(
                    "column '{}' changed type from {} to {}",
                    field.name(),
                    old.data_type(),
                    portable_type(field.data_type())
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
        // A refresh model is never rebuilt whole, so `--full-refresh` cannot fix it.
        let remedy = match model.refresh {
            Some(_) => format!("delete {out} to rebuild it"),
            None => "run `pqflow run --full-refresh` to rebuild it".to_string(),
        };
        bail!(
            "model '{}' cannot append to its output: {}; {remedy}",
            model.name,
            problems.join("; ")
        );
    }
    Ok(())
}

/// Whether every value of the text column `column` casts to `data_type`.
async fn all_read_as(rows: &DataFrame, column: &str, data_type: &DataType) -> Result<bool> {
    let unreadable = ident(column)
        .is_not_null()
        .and(try_cast(ident(column), data_type.clone()).is_null());
    let found = rows.clone().filter(unreadable)?.limit(0, Some(1))?;
    Ok(found.count().await? == 0)
}

/// `write_parquet` returns one batch with a single `count` column.
pub(crate) fn written_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .filter_map(|b| b.column(0).as_primitive_opt::<UInt64Type>())
        .map(|a| a.iter().flatten().sum::<u64>())
        .sum()
}

/// The URL DataFusion reads or writes a model's output at. Directory outputs
/// end in `/`: on object stores DataFusion cannot check whether a path is a
/// directory, so without it the path is taken for a single file.
pub(crate) fn output_url(model: &Model, out: &Location) -> String {
    let url = out.url();
    if model.writes_directory() {
        format!("{url}/")
    } else {
        url
    }
}

async fn read_options(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
) -> Result<ParquetReadOptions<'static>> {
    let partition_cols = partition_types::read(ctx, model, out).await?;
    Ok(ParquetReadOptions::default().table_partition_cols(partition_cols))
}

/// Make a model's output queryable by name. Partition columns come back from
/// the directory names, in the types the files record (`partition_types`). An
/// output directory with no files (every partition removed by a lookback run) has no schema to read, so
/// it is not registered and models reading it fail as if it were unbuilt.
///
/// `sorted` says the output was written with the model's current `sort_by`.
/// Only then does a single-file table declare that order, so DataFusion can
/// skip a sort; a stale output would otherwise be returned unsorted. A
/// directory's files are sorted one by one, not across files, so it declares none.
///
/// An output with a `listed` list (a directory in remote storage) is read from
/// exactly the objects on it, not from everything under its path.
pub(crate) async fn register_model(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    sorted: bool,
    listed: Option<&[String]>,
) -> Result<()> {
    let listed = listed.filter(|_| model.writes_directory());
    if model.writes_directory() && !has_data(ctx, out, listed).await? {
        return Ok(());
    }
    let registered = match listed {
        Some(list) => {
            let table = remote_output::listed_table(ctx, model, out, list).await?;
            ctx.register_table(model.name.as_str(), table).map(drop)
        }
        None => {
            let mut options = read_options(ctx, model, out)
                .await
                .with_context(|| format!("registering model '{}'", model.name))?;
            if sorted && !model.writes_directory() && !model.sort_by.is_empty() {
                options = options.file_sort_order(vec![sort_exprs(model)]);
            }
            register_output(ctx, &model.name, &output_url(model, out), options).await
        }
    };
    registered.with_context(|| format!("registering model '{}'", model.name))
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
    /// Skip a selected model whose definition and inputs match its last build.
    pub skip_up_to_date: bool,
    /// Ignore the saved run state and replace it with this run's.
    pub reset_state: bool,
    /// Rebuild the frozen partitions of `refresh` models too.
    pub include_frozen: bool,
    /// The time `refresh` models use, in unix seconds; the system clock when `None`.
    pub now: Option<i64>,
    /// Print each built model's executed plan with its metrics after it writes.
    pub analyze: bool,
    /// Fail a write to a remote directory output at this point, for tests that
    /// look at the store as a crash there would leave it. Not reachable from
    /// the config, the command line or the environment.
    #[doc(hidden)]
    pub stop: Option<Stop>,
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

/// Refuse to run when `output_dir`, or anything a run writes or removes for
/// any model (both output layouts, the staging path and the snapshots), overlaps a source.
/// Compares paths only; nothing is read, created or deleted. Every model path
/// lies under `output_dir`, so the models are checked first to name the more
/// specific one; `output_dir` is reported when only it overlaps.
fn check_outputs_apart_from_sources(project: &Path, cfg: &Config, dag: &Dag) -> Result<()> {
    let root = output_root(project, cfg)?;
    let mut targets = Vec::new();
    for model in dag.models() {
        let name = &model.name;
        let paths = [
            ("output", root.join(&format!("{name}.parquet"))),
            ("output", root.join(name)),
            ("staging", staging_output(&root, name)),
        ];
        for (kind, path) in paths {
            targets.push((format!("model '{name}' {kind}"), path));
        }
    }
    targets.extend(snapshot::guarded_paths(
        &root,
        dag.models().iter().map(|m| m.name.as_str()),
    ));
    targets.push(("output_dir".to_string(), root));
    for (name, source) in source_locations(project, cfg)? {
        if let Some((what, target)) = targets.iter().find(|(_, t)| source.overlaps(t)) {
            if cfg.sources[name].database.is_some() {
                bail!(
                    "source '{name}' overlaps {what} ({target}): \
                     change output_dir or the connection; nothing was written"
                );
            }
            bail!(
                "source '{name}' ({source}) overlaps {what} ({target}): \
                 change output_dir or the source path; nothing was written"
            );
        }
    }
    Ok(())
}

/// Run the selected models in DAG order, printing a line per model as it
/// finishes and a summary at the end. Returns the per-model stats.
pub async fn run_with(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
) -> Result<Vec<ModelStats>> {
    run_recorded(project, cfg, dag, options, &mut Vec::new()).await
}

/// `run_with`, also recording each selected model's outcome in `records`, in
/// run order, whether the run succeeds or fails.
pub async fn run_recorded(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
    records: &mut Vec<ModelResult>,
) -> Result<Vec<ModelStats>> {
    records.clear();
    records.extend(
        dag.models()
            .iter()
            .filter(|m| options.selected.is_none_or(|s| s.contains(&m.name)))
            .map(|m| ModelResult::not_run(&m.name)),
    );
    // The model whose step is running, for an error that returns from the stage loop.
    let mut current = None;
    let result = run_stages(project, cfg, dag, options, records, &mut current).await;
    if let (Err(e), Some(name)) = (&result, current) {
        record_failure(records, &name, e, None);
    }
    result
}

fn record_failure(
    records: &mut [ModelResult],
    name: &str,
    error: &anyhow::Error,
    elapsed: Option<Duration>,
) {
    if let Some(r) = records.iter_mut().find(|r| r.name == name) {
        *r = ModelResult {
            status: ModelStatus::Failed,
            elapsed_ms: elapsed.map(millis),
            error: Some(format!("{error:#}")),
            ..ModelResult::not_run(name)
        };
    }
}

fn record_built(records: &mut [ModelResult], stats: &ModelStats) {
    if let Some(r) = records.iter_mut().find(|r| r.name == stats.name) {
        *r = ModelResult {
            status: ModelStatus::Built,
            rows: (!stats.view).then(|| stats.total_rows.unwrap_or(stats.rows_written)),
            bytes: (!stats.view).then_some(stats.bytes),
            elapsed_ms: Some(millis(stats.elapsed)),
            ..ModelResult::not_run(&stats.name)
        };
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

async fn run_stages(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
    records: &mut [ModelResult],
    current: &mut Option<String>,
) -> Result<Vec<ModelStats>> {
    cluster::check_supported(cfg)?;
    check_outputs_apart_from_sources(project, cfg, dag)?;
    let _lock = lock::acquire(&output_root(project, cfg)?).await?;
    let is_selected = |name: &str| options.selected.is_none_or(|s| s.contains(name));
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        vars::check(dag, model)?;
    }
    snapshot::check_run_local(
        cfg,
        &output_root(project, cfg)?,
        dag.models().iter().filter(|m| is_selected(&m.name)),
    )?;
    publish::check_supported(dag.models().iter().filter(|m| is_selected(&m.name)))?;
    let run_id = snapshot::new_run_id();
    println!("run id: {run_id}");
    let started = Instant::now();
    let now = options.now.unwrap_or_else(|| {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
    });
    let ctx = limited_context(project, cfg, cfg.memory_limit.as_ref()).await?;
    // Views are planned whether or not they are selected.
    let reads = sheet_source::reads_of(
        dag.models()
            .iter()
            .filter(|m| is_selected(&m.name) || !m.has_output()),
    );
    sheet_source::register_needed(&ctx, cfg, dag, &reads).await?;
    let name_width = dag
        .models()
        .iter()
        .filter(|m| is_selected(&m.name))
        .map(|m| m.name.len())
        .max()
        .unwrap_or(0);

    let root = output_root(project, cfg)?;
    // A reset starts empty, but a remote state's version is still read, so the
    // first save replaces that object only if no other run changed it.
    let (state_file, mut state) = StateFile::open(&ctx, &root, !options.reset_state).await?;
    check_upstream_built(&ctx, project, cfg, dag, &state, &is_selected).await?;
    if let Some(dir) = root.local_path() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    // The models of a stage that write a remote directory output save the
    // state themselves, through this.
    let commits = Commits::new(state_file, state.clone());
    // What the file holds, once known; a reset has to write it at least once.
    let mut saved = (!options.reset_state).then(|| state.clone());
    state.retain_models(dag);
    let mut stats = Vec::new();
    let mut skipped = 0;
    let mut measured: BTreeMap<String, Inputs> = BTreeMap::new();
    // The models with an output that were built, not skipped, in this run.
    let mut rebuilt = BTreeSet::new();
    // The models with an output whose variable values changed since their
    // last build, or that read one that did.
    let mut values_changed = BTreeSet::new();
    // Unselected views that do not plan; an error only if a selected model reads one.
    let mut broken_views = BTreeMap::new();
    let mut unpublished = Vec::new();
    for stage in dag.stages() {
        let mut to_build = Vec::new();
        let mut to_publish = Vec::new();
        for model in stage {
            *current = is_selected(&model.name).then(|| model.name.clone());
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
                record_built(records, &view_stats);
                stats.push(view_stats);
                to_publish.push((model, None, None));
                continue;
            }
            let out = model_output(project, cfg, model)?;
            if is_selected(&model.name) {
                // Sources are measured before the build, so one changed while
                // the model runs is seen as changed next time.
                let inputs = state::measure(&ctx, project, cfg, dag, model).await?;
                let upstream_rebuilt = state::reads(dag, model)
                    .tables
                    .keys()
                    .any(|t| rebuilt.contains(*t));
                // `--full-refresh` asks for incremental models to restart.
                let incremental =
                    matches!(model.materialization, Materialization::Incremental { .. });
                let changed = state.vars_changed(model)
                    || state::reads(dag, model)
                        .tables
                        .keys()
                        .any(|t| values_changed.contains(*t));
                if changed {
                    values_changed.insert(model.name.clone());
                }
                let restart_models = changed && incremental;
                let restart = (options.full_refresh || changed) && incremental;
                if options.skip_up_to_date
                    && !restart
                    && !upstream_rebuilt
                    && state.is_up_to_date(model, &inputs)
                    && out.exists(&ctx).await?
                {
                    println!("{}", skipped_line(&model.name, name_width));
                    let listed = state.output_list(&model.name);
                    register_model(&ctx, model, &out, true, listed).await?;
                    skipped += 1;
                    if let Some(r) = records.iter_mut().find(|r| r.name == model.name) {
                        r.status = ModelStatus::Skipped;
                    }
                    to_publish.push((model, Some(out), None));
                    continue;
                }
                if options.explain {
                    let plan = explain_model(&ctx, model).await?;
                    println!("── plan: {} ──\n{plan}", model.name);
                }
                let place = cluster::place(&ctx, project, cfg, dag, model).await?;
                if let (true, Some(place)) = (options.explain, &place) {
                    let side = if place.on_cluster {
                        "on the cluster"
                    } else {
                        "here"
                    };
                    println!("{} runs {side}: {}", model.name, place.why);
                }
                let job = match place {
                    Some(place) if place.on_cluster => {
                        Some(Job::new(&ctx, project, cfg, dag, &state, model).await?)
                    }
                    _ => None,
                };
                measured.insert(model.name.clone(), inputs);
                let since = match options.full_refresh || restart_models {
                    true => None,
                    false => published_watermark(&ctx, model, &out, &state).await?,
                };
                to_publish.push((model, Some(out.clone()), since));
                let last = state.refreshed(model);
                let refresh = RefreshRun {
                    now,
                    include_frozen: options.include_frozen,
                    full_refresh: options.full_refresh,
                    last,
                    plans: Plans::new(options.analyze),
                    restart: restart_models,
                };
                let replace = ReplaceRun {
                    root: root.clone(),
                    run_id: run_id.clone(),
                    keep: snapshot::keep(cfg, model),
                    commits: commits.clone(),
                    stop: options.stop,
                };
                to_build.push((model.clone(), out, refresh, replace, job));
            } else if out.exists(&ctx).await? {
                // Unselected: read its existing output.
                let sorted = state.built_as_defined(model);
                let listed = state.output_list(&model.name);
                register_model(&ctx, model, &out, sorted, listed).await?;
            }
        }
        *current = None;
        let names: Vec<String> = to_build.iter().map(|(m, ..)| m.name.clone()).collect();
        // Nothing renames a remote output into place atomically, so a run that
        // dies mid-build must not leave an entry saying the model is up to date.
        if root.local_path().is_none() && !names.is_empty() {
            for name in &names {
                state.forget(name);
            }
            // Saved even when nothing changed: a run that overlaps this one
            // fails here, before building, rather than after.
            commits.save(&ctx, &state).await?;
            saved = Some(state.clone());
        }
        commits.begin_stage(&state).await;
        let (built, mut refreshed, unchanged, failure) = build_stage(
            &ctx,
            &commits,
            to_build,
            options,
            name_width,
            cfg.memory_limit.as_ref(),
            records,
        )
        .await;
        commits.end_stage(&mut state).await;
        // A model that did not finish loses its entry, so it is rebuilt next time.
        for model in names.iter().filter_map(|n| dag.get(n)) {
            match (
                built.iter().any(|s| s.name == model.name),
                measured.remove(&model.name),
            ) {
                (true, Some(inputs)) => {
                    let times = refreshed.remove(&model.name).unwrap_or_default();
                    state.record(model, inputs, times);
                }
                _ => state.forget(&model.name),
            }
        }
        // A refresh model that rewrote nothing leaves its readers' inputs as they were.
        rebuilt.extend(
            built
                .iter()
                .filter(|s| !unchanged.contains(&s.name))
                .map(|s| s.name.clone()),
        );
        stats.extend(built);
        let result = if saved.as_ref() != Some(&state) {
            commits
                .save(&ctx, &state)
                .await
                .map(|()| saved = Some(state.clone()))
        } else {
            Ok(())
        };
        // After the save, so a publish that is cut short never costs a build.
        let result = match result {
            Ok(()) => {
                to_publish.retain(|(m, ..)| {
                    !names.contains(&m.name) || stats.iter().any(|s| s.name == m.name)
                });
                unpublished
                    .extend(publish_stage(&ctx, to_publish, &mut state, records, name_width).await);
                match saved.as_ref() == Some(&state) {
                    true => Ok(()),
                    false => commits
                        .save(&ctx, &state)
                        .await
                        .map(|()| saved = Some(state.clone())),
                }
            }
            failed => failed,
        };
        // Said here too: a failed build ends the run before the summary.
        let failure = failure.map(|e| match unpublished.is_empty() {
            true => e,
            false => e.context(unpublished.join("\n")),
        });
        match (failure, result) {
            (Some(e), Ok(())) => return Err(e),
            (Some(e), Err(save)) => {
                return Err(e.context(format!("and could not save the run state: {save:#}")))
            }
            (None, result) => result?,
        }
    }
    // Stats in run order, whatever order the models finished in.
    let order = |name: &str| dag.models().iter().position(|m| m.name == name);
    stats.sort_by_key(|s| order(&s.name));
    println!("{}", summary(&stats, skipped, started.elapsed()));
    if !unpublished.is_empty() {
        bail!(
            "{}\nthe models are built; the next run publishes them again",
            unpublished.join("\n")
        );
    }
    Ok(stats)
}

/// The watermark of an output a merge is about to update, when that output is
/// what the model's table holds: the table then only needs the rows from it on.
async fn published_watermark(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    state: &State,
) -> Result<Option<ScalarValue>> {
    let (Some(publish), Materialization::Incremental { updated_at }) =
        (&model.publish, &model.materialization)
    else {
        return Ok(None);
    };
    let listed = state.output_list(&model.name);
    if model.unique_key.is_empty() || !has_data(ctx, out, listed).await? {
        return Ok(None);
    }
    let current = state::output_id(ctx, out).await;
    if !current.is_some_and(|id| state.is_published(&model.name, &publish.record(model, id))) {
        return Ok(None);
    }
    max_value(ctx, model, out, updated_at, listed)
        .await
        .map(Some)
}

/// Publish the stage's models whose table does not hold their current output,
/// each with its output and the watermark its changed rows start at. A failure is returned
/// as text and stops nothing: the output is good and other models may read it.
async fn publish_stage(
    ctx: &SessionContext,
    models: Vec<(&Model, Option<Location>, Option<ScalarValue>)>,
    state: &mut State,
    records: &mut [ModelResult],
    name_width: usize,
) -> Vec<String> {
    let mut failures = Vec::new();
    for (model, out, since) in models {
        let Some(publish) = &model.publish else {
            continue;
        };
        let name = &model.name;
        // A view has no output to compare, so it is published every time.
        let record = match &out {
            Some(out) => state::output_id(ctx, out)
                .await
                .map(|id| publish.record(model, id)),
            None => None,
        };
        if record.as_ref().is_some_and(|r| state.is_published(name, r)) {
            continue;
        }
        match publish::publish(ctx, model, publish, since.as_ref(), name_width).await {
            Ok(line) => {
                println!("{line}");
                if let Some(record) = record {
                    state.record_published(name, record);
                }
            }
            Err(e) => {
                let error = format!("{e:#}");
                if let Some(r) = records.iter_mut().find(|r| r.name == *name) {
                    // Rows and size stay: the model was built.
                    r.status = ModelStatus::Failed;
                    r.error = Some(error.clone());
                }
                failures.push(error);
            }
        }
    }
    failures
}

/// Plan a view's SQL and register it by name; it is read, not stored, so every
/// query sees the current rows of its inputs.
pub(crate) async fn register_view(ctx: &SessionContext, model: &Model) -> Result<()> {
    let df = vars::bind(
        ctx.sql(&model.sql)
            .await
            .with_context(|| format!("planning model '{}'", model.name))?,
        model,
    )?;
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
        partitions: None,
        refresh: None,
        cluster: false,
    })
}

/// Build one stage's models, at most `options.max_jobs()` at a time, and
/// register each output as it finishes. After a failure the models already
/// running finish, nothing new starts, and the first error is returned along
/// with the stats of the models that did build and the refresh times of the
/// `refresh` models among them.
async fn build_stage(
    ctx: &SessionContext,
    commits: &Commits,
    models: Vec<(Model, Location, RefreshRun, ReplaceRun, Option<Job>)>,
    options: &RunOptions<'_>,
    name_width: usize,
    run_limit: Option<&MemoryLimit>,
    records: &mut [ModelResult],
) -> (
    Vec<ModelStats>,
    BTreeMap<String, BTreeMap<String, i64>>,
    BTreeSet<String>,
    Option<anyhow::Error>,
) {
    // The most models that can use the run-wide pool at once.
    let sharing = models.iter().filter(|(m, ..)| m.memory_limit.is_none());
    let sharing = sharing.count().min(options.max_jobs());
    let mut pending = models.into_iter();
    let mut running = JoinSet::new();
    // Each task's model and spawn time, to name a model whose task panicked.
    let mut spawned = HashMap::new();
    let mut stats = Vec::new();
    let mut refreshed = BTreeMap::new();
    let mut unchanged = BTreeSet::new();
    let mut failure: Option<anyhow::Error> = None;
    loop {
        while failure.is_none() && running.len() < options.max_jobs() {
            let Some((model, out, refresh, replace, job)) = pending.next() else {
                break;
            };
            let ctx = ctx.clone();
            let full_refresh = options.full_refresh || refresh.restart;
            let run_limit = run_limit.cloned();
            let name = model.name.clone();
            let handle = running.spawn(async move {
                let built = match model_context(&ctx, &model, run_limit.as_ref(), sharing) {
                    Ok(model_ctx) => {
                        build_model(
                            &model_ctx,
                            model.clone(),
                            out,
                            full_refresh,
                            &refresh,
                            &replace,
                            job.as_ref(),
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
                built.map_err(|e| name_limit(e, &model, run_limit.as_ref()))
            });
            spawned.insert(handle.id(), (name, Instant::now()));
        }
        let Some(joined) = running.join_next_with_id().await else {
            break;
        };
        let (id, outcome) = match joined {
            Ok((id, result)) => (id, result),
            Err(e) => (
                e.id(),
                Err(anyhow::Error::new(e).context("a model task panicked")),
            ),
        };
        let origin = spawned.remove(&id);
        let finished = match outcome {
            Ok((model, model_stats, times, kept, blocks)) => {
                println!("{}", model_stats.line(name_width));
                for (label, plan) in &blocks {
                    println!(
                        "── analyze: {} · {label} ──\n{}",
                        model.name,
                        DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(true)
                    );
                }
                refreshed.insert(model.name.clone(), times);
                if kept {
                    unchanged.insert(model.name.clone());
                }
                record_built(records, &model_stats);
                let listed = commits.list(&model.name).await;
                let registered =
                    register_model(ctx, &model, &model_stats.location, true, listed.as_deref())
                        .await;
                stats.push(model_stats);
                registered
            }
            Err(e) => Err(e),
        };
        if let Err(e) = finished {
            if let Some((name, since)) = origin {
                record_failure(records, &name, &e, Some(since.elapsed()));
            }
            failure.get_or_insert(e);
        }
    }
    (stats, refreshed, unchanged, failure)
}

/// The context a model builds in: the shared one without a limit, else a copy
/// with as many partitions as its pool allows: its own pool, or the run's,
/// which up to `sharing` models use at once. The copy shares the catalog and
/// the object store registry, so it sees every table registered so far.
fn model_context(
    ctx: &SessionContext,
    model: &Model,
    run_limit: Option<&MemoryLimit>,
    sharing: usize,
) -> Result<SessionContext> {
    let (limit, sharing) = match (&model.memory_limit, run_limit) {
        (Some(limit), _) => (limit, 1),
        (None, Some(limit)) => (limit, sharing),
        (None, None) => return Ok(ctx.clone()),
    };
    let mut builder = SessionStateBuilder::new_from_existing(ctx.state());
    if model.memory_limit.is_some() {
        let runtime = runtime_builder(Some(limit))
            .with_object_store_registry(ctx.runtime_env().object_store_registry.clone())
            .build_arc()?;
        builder = builder.with_runtime_env(runtime);
    }
    let mut state = builder.build();
    fit_to_limit(state.config_mut(), limit, sharing);
    Ok(SessionContext::new_with_state(state))
}

/// Say which model and limit a `ResourcesExhausted` failure hit, and what to
/// set when it was the open files of a partitioned write.
fn name_limit(e: anyhow::Error, model: &Model, run_limit: Option<&MemoryLimit>) -> anyhow::Error {
    let exhausted =
        e.chain().find_map(
            |cause| match cause.downcast_ref::<DataFusionError>()?.find_root() {
                DataFusionError::ResourcesExhausted(message) => Some(message),
                _ => None,
            },
        );
    let Some(message) = exhausted else {
        return e;
    };
    // The pool names the operator it refused. Row groups are buffered per open
    // file and can't spill, so many partitions need many of them at once.
    let hint = if !model.partition_by.is_empty() && message.contains("for ParquetSink(") {
        "; every open partition buffers a row group: set a smaller max_row_group_size, such as \
         10000 (the files get slightly larger), or raise the limit"
    } else {
        ""
    };
    match (&model.memory_limit, run_limit) {
        (Some(limit), _) => anyhow::anyhow!(
            "model '{}' exceeded its memory_limit of {}: {e:#}{hint}",
            model.name,
            limit.text
        ),
        (None, Some(limit)) => anyhow::anyhow!(
            "model '{}' exceeded the memory_limit of {}: {e:#}{hint}",
            model.name,
            limit.text
        ),
        // No limit anywhere: not a limit failure, so leave the error alone.
        (None, None) => e,
    }
}

/// Write one model and measure it.
async fn build_model(
    ctx: &SessionContext,
    model: Model,
    out: Location,
    full_refresh: bool,
    refresh: &RefreshRun,
    replace: &ReplaceRun,
    job: Option<&Job>,
) -> Result<(Model, ModelStats, BTreeMap<String, i64>, bool, Blocks)> {
    let t = Instant::now();
    let write = || write_model(ctx, &model, &out, full_refresh, refresh, replace, job);
    // The failure alone: its context repeats it.
    let lost = |e: &anyhow::Error| Some(format!("model '{}': {}", model.name, query_failure(e)?));
    let mut written = write().await;
    // Nothing is swapped in before the last row has arrived, and a write
    // starts by clearing its staging, so it can start over.
    if let Some(why) = written.as_ref().err().and_then(lost) {
        eprintln!("{why}; trying once more");
        refresh.plans.take();
        written = write().await;
    }
    let written = written.map_err(|e| match lost(&e) {
        Some(why) => anyhow::anyhow!(why),
        None => e,
    })?;
    let listed = replace.commits.list(&model.name).await;
    let listed = listed.as_deref().filter(|_| model.writes_directory());
    let mut partitions_rewritten = None;
    let mut refresh_counts = None;
    let mut refreshed = BTreeMap::new();
    let mut unchanged = false;
    let (rows_written, total_rows) = match written {
        Written::Rebuilt(rows) => (rows, None),
        Written::Appended(rows) => (rows, Some(count_rows(ctx, &model, &out, listed).await?)),
        Written::Rewrote {
            rows,
            rewrote,
            partitions,
        } => {
            partitions_rewritten = Some((rewrote, partitions));
            (
                rows,
                Some(total_rows(ctx, &model, &out, listed, partitions).await?),
            )
        }
        Written::Refreshed {
            rows,
            checked,
            rewrote,
            partitions,
            refreshed: times,
            had_output,
        } => {
            unchanged = had_output && rewrote == 0;
            refresh_counts = Some((checked, rewrote));
            refreshed = times;
            (
                rows,
                Some(total_rows(ctx, &model, &out, listed, partitions).await?),
            )
        }
    };
    let (exists, bytes) = match listed {
        // A lookback run may have removed every partition, which leaves a
        // local directory but no object.
        Some(list) => {
            let objects = listed_objects(ctx, &out, list).await?;
            let bytes = objects.iter().map(|(_, meta)| meta.size).sum();
            (!objects.is_empty() || total_rows.is_some(), bytes)
        }
        None => (out.exists(ctx).await?, out.size(ctx).await?),
    };
    if !exists {
        bail!("model '{}' produced no output", model.name);
    }
    let model_stats = ModelStats {
        name: model.name.clone(),
        location: out.clone(),
        rows_written,
        total_rows,
        bytes,
        elapsed: t.elapsed(),
        view: false,
        partitions: partitions_rewritten,
        refresh: refresh_counts,
        cluster: job.is_some(),
    };
    Ok((
        model,
        model_stats,
        refreshed,
        unchanged,
        refresh.plans.take(),
    ))
}

/// True if the output directory holds at least one file; an empty one (left
/// by a lookback run that removed every partition) counts as no output. An
/// output with a `listed` list has data when an object on it is there.
pub(crate) async fn has_data(
    ctx: &SessionContext,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<bool> {
    match listed {
        Some(list) => Ok(!listed_objects(ctx, out, list).await?.is_empty()),
        None => Ok(!out.files(ctx).await?.is_empty()),
    }
}

/// A model's output as a DataFrame: the objects on `listed` when the output
/// has a list, else everything under its path.
pub(crate) async fn read_model(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<DataFrame> {
    match listed {
        Some(list) => {
            Ok(ctx.read_table(remote_output::listed_table(ctx, model, out, list).await?)?)
        }
        None => {
            let options = read_options(ctx, model, out).await?;
            Ok(read_output(ctx, &output_url(model, out), options).await?)
        }
    }
}

/// Rows in an output of `partitions` partitions; reading one with no files is an error.
async fn total_rows(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
    partitions: u64,
) -> Result<u64> {
    match partitions {
        0 => Ok(0),
        _ => count_rows(ctx, model, out, listed).await,
    }
}

pub(crate) async fn count_rows(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<u64> {
    let rows = read_model(ctx, model, out, listed)
        .await?
        .count()
        .await
        .with_context(|| format!("counting rows of model '{}'", model.name))?;
    Ok(rows as u64)
}

/// The indented physical plan of a model's SELECT.
async fn explain_model(ctx: &SessionContext, model: &Model) -> Result<String> {
    let plan = vars::bind(
        ctx.sql(&model.sql)
            .await
            .with_context(|| format!("planning model '{}'", model.name))?,
        model,
    )?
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
    state: &State,
    is_selected: &impl Fn(&str) -> bool,
) -> Result<()> {
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        for dep in model.deps.iter().filter(|d| !is_selected(d)) {
            let mut built = dag.get(dep).is_some();
            // A view is built when every table behind it is.
            for table in tables_behind(dag, dep).filter(|t| !is_selected(&t.name)) {
                let out = model_output(project, cfg, table)?;
                built &= if table.writes_directory() {
                    has_data(ctx, &out, state.output_list(&table.name)).await?
                } else {
                    out.exists(ctx).await?
                };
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

/// A context with every source and every model output built so far. Sheets
/// are fetched only if a model reads them.
pub async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    context_with_models_for(project, cfg, dag, &sheet_source::reads_of(dag.models())).await
}

/// `context_with_models`, fetching only the sheets that reading `tables` needs.
pub async fn context_with_models_for(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    let ctx = context(project, cfg).await?;
    sheet_source::register_needed(&ctx, cfg, dag, tables).await?;
    let state = state::read_saved(&ctx, &output_root(project, cfg)?).await?;
    for model in dag.models().iter().filter(|m| m.has_output()) {
        let out = model_output(project, cfg, model)?;
        if out.exists(&ctx).await? {
            let sorted = state.built_as_defined(model);
            register_model(&ctx, model, &out, sorted, state.output_list(&model.name)).await?;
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
    // A query that does not parse is reported by the planner below.
    let tables = crate::dag::table_refs(sql).unwrap_or_default();
    let ctx = context_with_models_for(project, cfg, dag, &tables).await?;
    vars::plan_query(&ctx, sql, &cfg.resolved_vars)
        .await?
        .show()
        .await?;
    Ok(())
}

/// One line per model in run order: `name  <- dep, dep (source)`.
pub fn render_dag(dag: &Dag) -> String {
    let width = name_width(dag);
    dag.models().iter().map(|m| reads_line(m, width)).collect()
}

/// Width the model names are padded to so the `<-` columns line up.
pub(crate) fn name_width(dag: &Dag) -> usize {
    dag.models().iter().map(|m| m.name.len()).max().unwrap_or(0)
}

/// `name  <- dep, dep (source)` and a newline, the name padded to `width`.
pub(crate) fn reads_line(model: &Model, width: usize) -> String {
    let inputs: Vec<String> = model
        .sources
        .iter()
        .map(|s| format!("{s} (source)"))
        .chain(model.deps.iter().cloned())
        .collect();
    let inputs = if inputs.is_empty() {
        "(nothing)".to_string()
    } else {
        inputs.join(", ")
    };
    format!("{:<width$}  <- {inputs}\n", model.name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partitions_scale_with_a_models_share_of_the_limit() {
        for (limit, models, cpus, expected) in [
            ("8MB", 1, 8, 1),
            ("511MB", 1, 8, 1),
            ("512MB", 1, 8, 2),
            ("2GB", 1, 8, 8),
            ("16GB", 1, 8, 8),
            ("2GB", 1, 4, 4),
            // Models running at once share the pool.
            ("2GB", 3, 8, 2),
            ("2GB", 8, 8, 1),
            ("2GB", 20, 8, 1),
            ("2GB", 0, 8, 8),
        ] {
            let limit = MemoryLimit::parse(limit).unwrap();
            let partitions = limited_partitions(&limit, models, cpus);
            assert_eq!(partitions, expected, "{} {models} {cpus}", limit.text);
        }
    }
}
