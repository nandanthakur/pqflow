//! Registering the config's sources as tables, whatever their kind or format.
//!
//! A command opens only the sources that what it plans reads (`open`), so one that is
//! missing or unreachable stops only the commands that read it. `catalog` describes
//! them all, and registers them itself.

use crate::connectors::arrow_source;
use crate::connectors::excel;
use crate::connectors::json_source;
use crate::connectors::source_columns::{self, Folder};
use crate::project::config::{
    Compression, Config, Connector, FileSource, MemoryLimit, Source, SourceFormat,
};
use crate::project::connector::Opening;
use crate::project::dag::{reads, Dag, Model};
use crate::project::output_paths::output_root;
use crate::project::session::session_with;
use crate::storage::location::{list_meta, register_object_stores, Location, Scheme};
use anyhow::{anyhow, bail, Context, Result};
use datafusion::catalog::TableProvider;
use datafusion::datasource::file_format::options::ArrowReadOptions;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::DataFusionError;
use datafusion::prelude::*;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

/// A SessionContext with object stores for every bucket in the config; no table
/// is registered yet.
pub(crate) fn base_context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    let ctx = output_context(project, cfg, None)?;
    let sources = source_locations(project, cfg)?;
    register_object_stores(&ctx, sources.iter().map(|(_, l)| l))?;
    Ok(ctx)
}

/// A SessionContext with the object store of the outputs, and a spilling memory
/// pool of `limit` when one is given. `open` adds the sources that are read.
pub(crate) fn output_context(
    project: &Path,
    cfg: &Config,
    limit: Option<&MemoryLimit>,
) -> Result<SessionContext> {
    let ctx = session_with(limit)?;
    register_object_stores(&ctx, [&output_root(project, cfg)?])?;
    Ok(ctx)
}

/// Where each source's files are. A connector that reads no file has none.
pub(crate) fn source_locations<'a>(
    project: &Path,
    cfg: &'a Config,
) -> Result<Vec<(&'a String, Location)>> {
    cfg.sources
        .iter()
        .filter_map(|(name, source)| Some((name, source.path()?)))
        .map(|(name, path)| {
            let loc = Location::parse(project, path).with_context(|| format!("source '{name}'"))?;
            Ok((name, loc))
        })
        .collect()
}

/// What the SQL of `models` reads: other models and sources, by name.
pub(crate) fn reads_of<'a>(models: impl IntoIterator<Item = &'a Model>) -> BTreeSet<String> {
    models
        .into_iter()
        .flat_map(|m| m.deps.iter().chain(&m.sources))
        .cloned()
        .collect()
}

/// The sources that reading `tables` opens: the sources named, and those read
/// through views (a table model is read from its output, not its SQL).
fn needed<'a>(
    cfg: &'a Config,
    dag: &'a Dag,
    tables: &BTreeSet<String>,
) -> Vec<(&'a str, &'a Source)> {
    let mut names = BTreeSet::new();
    for table in tables {
        match dag.get(table) {
            Some(view) if !view.has_output() => names.extend(reads(dag, view).sources),
            Some(_) => {}
            None => names.extend(
                cfg.sources
                    .get_key_value(table)
                    .map(|(name, _)| name.as_str()),
            ),
        }
    }
    names
        .into_iter()
        .filter_map(|name| Some((name, cfg.sources.get(name)?)))
        .collect()
}

/// Register the sources that reading `tables` needs and `ctx` doesn't have yet.
/// The first failure stops the command; a source nothing reads is never opened.
pub(crate) async fn open(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    tables: &BTreeSet<String>,
) -> Result<()> {
    for (name, source) in needed(cfg, dag, tables) {
        if !ctx.table_exist(name)? {
            register(ctx, project, cfg, name, source).await?;
        }
    }
    Ok(())
}

async fn register(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    name: &str,
    source: &Source,
) -> Result<()> {
    let file = match source {
        Source::File(file) => file,
        Source::Connector(connector) => {
            return register_connector(ctx, project, cfg, name, connector).await;
        }
    };
    let loc = Location::parse(project, &file.path).with_context(|| format!("source '{name}'"))?;
    register_object_stores(ctx, [&loc])?;
    if !loc
        .exists(ctx)
        .await
        .with_context(|| format!("source '{name}'"))?
    {
        if loc.is_web() {
            bail!("source '{name}' not found at {loc}");
        }
        bail!("source '{name}' not found at {loc} (try `pqflow gen-data` first)");
    }
    let single_file = loc.is_file(ctx).await?;
    register_file(ctx, name, file, &loc.url(), single_file)
        .await
        .with_context(|| {
            if loc.is_web() {
                format!("registering source '{name}' from {loc}")
            } else {
                format!("registering source '{name}'")
            }
        })
}

/// Opens a source with a `type` and registers its table.
pub(crate) async fn register_connector(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    name: &str,
    connector: &Connector,
) -> Result<()> {
    let table = table_of(project, cfg, name, connector)
        .await
        .with_context(|| format!("registering source '{name}'"))?;
    ctx.register_table(name, table)?;
    Ok(())
}

/// The table of a source with a `type`. One that reads all its rows is opened on the first
/// ask, and the others get what that one got.
pub async fn table_of(
    project: &Path,
    cfg: &Config,
    name: &str,
    connector: &Connector,
) -> Result<Arc<dyn TableProvider>> {
    let source = &connector.source;
    let opening = Opening::new(name, project);
    if !source.reads_on_open() {
        return source.open(opening).await;
    }
    let mut opened = cfg.sources.opened.0.lock().await;
    if !opened.contains_key(name) {
        let result = source.open(opening).await.map_err(|e| format!("{e:#}"));
        opened.insert(name.to_string(), result);
    }
    opened[name].clone().map_err(|message| anyhow!(message))
}

/// The compression `register_file` reads a source with. A single file, or a
/// source with a `compression` key, is read as configured. A CSV or JSON
/// folder without one is listed: its files must all be of one kind, else the
/// source is ambiguous and this fails naming one file of each kind.
pub(crate) async fn resolve_compression(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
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

/// Register a file source with the reader for its format. A directory reads only
/// the files with the format's own extension (and its compression's, see
/// `resolve_compression`); DataFusion applies that filter to a single file
/// too, so one is registered with no extension filter and is read whatever it
/// is called.
pub(crate) async fn register_file(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    single_file: bool,
) -> datafusion::error::Result<()> {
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
                true => json_source::of_file(ctx, url, compression)
                    .await?
                    .map(Arc::unwrap_or_clone),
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
