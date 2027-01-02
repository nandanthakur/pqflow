//! Registering the config's sources as tables, whatever their kind or format.
//!
//! A command opens only the sources that what it plans reads (`open`), so one that is
//! missing or unreachable stops only the commands that read it. `catalog` describes
//! them all, and registers them itself.

use crate::inputs::arrow_source;
use crate::inputs::decoded::{decode, is_decoded, Decoded};
use crate::inputs::excel;
use crate::inputs::file_names::{Files, Named};
use crate::inputs::json_source;
use crate::inputs::sampled;
use crate::inputs::source_columns::{self, Folder};
use crate::inputs::work::Work;
use crate::inputs::written;
use crate::project::config::{
    Compression, Config, Connector, FileSource, MemoryLimit, Source, SourceFormat,
};
use crate::project::connector::BoxFuture;
use crate::project::dag::{reads, Dag, Model};
use crate::project::loaded::Loaded;
use crate::project::output_paths::output_root;
use crate::project::session::project_session;
use crate::storage::file_schemas::Found;
use crate::storage::folder_files::{addresses, list, read_files, Wanted};
use crate::storage::location::{register_object_stores, Location, Scheme};
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::requests::in_order;
use anyhow::{bail, Context, Error, Result};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{plan_err, TableReference};
use datafusion::datasource::file_format::options::{ArrowReadOptions, ReadOptions};
use datafusion::datasource::listing::{ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::error::DataFusionError;
use datafusion::prelude::*;
use futures::{StreamExt, TryStreamExt};
use std::collections::BTreeSet;
use std::sync::Arc;

/// A SessionContext with object stores for every bucket in the config; no table
/// is registered yet.
pub(crate) fn base_context(loaded: &Loaded) -> Result<SessionContext> {
    let ctx = output_context(loaded, None)?;
    let sources = source_locations(loaded)?;
    register_object_stores(&ctx, sources.iter().map(|(_, l)| l))?;
    Ok(ctx)
}

/// A SessionContext with the object store of the outputs, and a spilling memory
/// pool of `limit` when one is given. `open` adds the sources that are read.
pub(crate) fn output_context(
    loaded: &Loaded,
    limit: Option<&MemoryLimit>,
) -> Result<SessionContext> {
    let ctx = project_session(loaded.config(), limit)?;
    let elsewhere = loaded.elsewhere().values().map(|other| &other.location);
    register_object_stores(&ctx, [&output_root(loaded)?].into_iter().chain(elsewhere))?;
    Ok(ctx)
}

/// Where each source's files are. A connector that reads no file has none.
pub(crate) fn source_locations(loaded: &Loaded) -> Result<Vec<(&String, Location)>> {
    loaded
        .config()
        .sources
        .iter()
        .filter_map(|(name, source)| Some((name, source.path()?)))
        .map(|(name, path)| {
            let loc =
                Location::parse(loaded.root(), path).with_context(|| format!("source '{name}'"))?;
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
/// Several are opened at once. Of those that fail, the first by name stops the command,
/// whichever answered first; a source nothing reads is never opened.
pub(crate) async fn open(
    ctx: &SessionContext,
    work: &Work<'_>,
    tables: &BTreeSet<String>,
) -> Result<()> {
    let mut opening = Vec::new();
    for (name, source) in needed(work.config(), work.dag(), tables) {
        if !ctx.table_exist(name)? {
            opening.push(register(ctx, work, name, source));
        }
    }
    in_order(opening)
        .try_collect::<()>()
        .await
        .of_kind(ErrorKind::SourceUnavailable)
}

/// As `open`, but one that fails doesn't stop the others. Returns those that did, by name.
pub(crate) async fn open_each(
    ctx: &SessionContext,
    work: &Work<'_>,
    tables: &BTreeSet<String>,
) -> Vec<(String, Error)> {
    let needed = needed(work.config(), work.dag(), tables);
    let opening = needed.into_iter().map(|(name, source)| async move {
        let opened = register(ctx, work, name, source).await;
        let e = opened.of_kind(ErrorKind::SourceUnavailable).err()?;
        Some((name.to_string(), e))
    });
    let failed = in_order(opening.collect());
    failed.filter_map(|failed| async { failed }).collect().await
}

async fn register(
    ctx: &SessionContext,
    work: &Work<'_>,
    name: &str,
    source: &Source,
) -> Result<()> {
    register_whole(ctx, work, name, source).await?;
    match work.sample() {
        Some(length) => sampled::keep_last(ctx, name, source, length)
            .await
            .with_context(|| format!("taking a sample of source '{name}'")),
        None => Ok(()),
    }
}

async fn register_whole(
    ctx: &SessionContext,
    work: &Work<'_>,
    name: &str,
    source: &Source,
) -> Result<()> {
    let file = match source {
        Source::File(file) => file,
        Source::Connector(connector) => {
            return register_connector(ctx, work, name, connector).await;
        }
    };
    let loc =
        Location::parse(work.root(), &file.path).with_context(|| format!("source '{name}'"))?;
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
    work: &Work<'_>,
    name: &str,
    connector: &Connector,
) -> Result<()> {
    let table = work
        .table_of(name, connector, other_source(work, connector))
        .await
        .with_context(|| format!("registering source '{name}'"))?;
    ctx.register_table(name, table)?;
    Ok(())
}

/// The rows of the source that `connector` needs, in a context of their own: a model that doesn't
/// name that source has no table for it. It can need another one in its turn; the config has
/// none that leads back to itself.
fn other_source<'a>(
    work: &'a Work<'_>,
    connector: &'a Connector,
) -> BoxFuture<'a, Result<Option<DataFrame>>> {
    Box::pin(async move {
        let Some(name) = connector.source.reads_source() else {
            return Ok(None);
        };
        let source = work.config().sources.get(name);
        let source = source.with_context(|| format!("source '{name}' is not in [sources]"))?;
        let ctx = output_context(work, None)?;
        register(&ctx, work, name, source).await?;
        Ok(Some(ctx.table(TableReference::bare(name)).await?))
    })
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
    if !source.format.has_text() {
        return Ok(Compression::None);
    }
    if single_file || source.compression.is_some() {
        return Ok(configured);
    }
    let table_url = ListingTableUrl::parse(url)?;
    let metas = list(ctx, &table_url, source.all_files, |file| source.reads(file)).await?;
    let mut kinds: Vec<(Compression, String)> = Vec::new();
    for meta in &metas {
        let file = meta.location.as_ref();
        let kind = match source.files {
            Some(_) => Some(Compression::guess(file)),
            None => (Compression::ALL.into_iter()).find(|c| file.ends_with(&source.suffix(*c))),
        };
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

/// Registers `url` as the table `name`: one file, or the files of a folder and its subfolders that
/// are `wanted`. Without a `schema`, DataFusion finds one
/// that fits all the files.
async fn register_table<'a>(
    ctx: &SessionContext,
    name: &str,
    url: &str,
    wanted: Option<&Wanted<'_>>,
    options: impl ReadOptions<'a>,
    schema: Option<&Schema>,
) -> datafusion::error::Result<()> {
    let listing = options.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
    let schema = schema.cloned().map(Arc::new);
    let table_url = ListingTableUrl::parse(url)?;
    let files = match wanted {
        None => Vec::new(),
        Some(wanted) => read_files(ctx, &table_url, wanted).await?,
    };
    let Some(wanted) = wanted.filter(|_| !files.is_empty()) else {
        // Of a folder without files, DataFusion says what is wrong with it.
        return ctx
            .register_listing_table(name, url, listing, schema, None)
            .await;
    };
    let schema = match schema {
        Some(schema) => schema,
        None => {
            let store = ctx.runtime_env().object_store(&table_url)?;
            let format = &listing.format;
            format.infer_schema(&ctx.state(), &store, &files).await?
        }
    };
    let config = ListingTableConfig::new_with_multi_paths(addresses(&table_url, &files, wanted)?)
        .with_listing_options(listing)
        .with_schema(schema);
    let statistics = ctx.runtime_env().cache_manager.get_file_statistic_cache();
    let table = ListingTable::try_new(config)?.with_cache(statistics);
    ctx.register_table(name, Arc::new(table))?;
    Ok(())
}

/// Register a file source with the reader for its format. A directory reads only
/// the files with the format's own extension (and its compression's, see
/// `resolve_compression`), or those that `files` names; DataFusion applies that filter to a single
/// file too, so one is registered with no extension filter and is read whatever it
/// is called.
pub(crate) async fn register_file(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    single_file: bool,
) -> datafusion::error::Result<()> {
    if let Some(pattern) = source.files.as_ref().filter(|_| single_file) {
        return plan_err!("files = \"{pattern}\" is for a folder, and {url} is a file");
    }
    // DataFusion sees for itself that a local path is a folder. Of an address it takes the
    // slash at the end for that, and without one it wants a file with the right extension.
    let is_folder = !single_file && url.contains("://") && !url.ends_with('/');
    let url = &format!("{url}{}", if is_folder { "/" } else { "" });
    if source.format == SourceFormat::Excel {
        return excel::register(ctx, name, source, url, single_file).await;
    }
    let compression = resolve_compression(ctx, name, source, url, single_file).await?;
    let decoded = |encoding| decode(ctx, name, source, encoding, compression, url, single_file);
    let mut reading = match source.encoding.is_some() || !source.layout.is_plain() {
        true => decoded(source.encoding).await?,
        false => Decoded {
            source: FileSource {
                compression: Some(compression),
                ..source.clone()
            },
            url: url.clone(),
            files: Files::new(&ListingTableUrl::parse(url)?, single_file),
        },
    };
    let mut registered = register_files(ctx, name, &reading, single_file).await;
    if registered.as_ref().is_err_and(json_source::is_marked) {
        reading = decoded(None).await?;
        registered = register_files(ctx, name, &reading, single_file).await;
    }
    let is_one_table = registered?;
    let Decoded { source, files, .. } = reading;
    if let Some(column) = source.file_name.as_ref().filter(|_| is_one_table) {
        let table = ctx.table_provider(name).await?;
        let table = table.downcast_ref::<ListingTable>();
        let table = table.expect("register_table makes one").clone();
        let named = Named::new(name, column, table, files)?;
        ctx.deregister_table(name)?;
        ctx.register_table(name, Arc::new(named))?;
    }
    written::convert(ctx, name, &source).await
}

/// `register_file` for the formats that DataFusion reads. Whether one table has all the files:
/// else it is a view that `register_by_name` made, with the column of `file_name` in it.
async fn register_files(
    ctx: &SessionContext,
    name: &str,
    reading: &Decoded,
    single_file: bool,
) -> datafusion::error::Result<bool> {
    let Decoded {
        source,
        url,
        files: called,
    } = reading;
    let compression = source.compression.unwrap_or(Compression::None);
    let suffix = source.suffix(compression);
    let wanted = source.wanted(&suffix);
    let wanted = (!single_file).then_some(&wanted);
    let extension = match single_file || source.files.is_some() {
        true => "",
        false => suffix.as_str(),
    };
    match source.format {
        SourceFormat::Parquet => {
            let options = ParquetReadOptions::default().file_extension(extension);
            // Files that agree keep DataFusion's own schema. It refuses a column
            // whose type differs between files; those are widened or named.
            let registered = register_table(ctx, name, url, wanted, options.clone(), None);
            let Err(error) = registered.await else {
                return Ok(true);
            };
            if single_file {
                return Err(error);
            }
            match source_columns::folder_schema(ctx, name, source, url, compression).await? {
                Some(Found { schema, .. }) => {
                    register_table(ctx, name, url, wanted, options, Some(&schema)).await?
                }
                None => return Err(error),
            }
        }
        SourceFormat::Csv => {
            let options = CsvReadOptions::new()
                .has_header(source.has_header)
                .delimiter(source.delimiter)
                .file_compression_type(compression.to_file_compression())
                .file_extension(extension)
                // Else a large file is read in parts that can start inside a value.
                .newlines_in_values(is_decoded(url));
            // Without declared columns the types of a single file are left to DataFusion.
            let is_declared = !source.columns.is_empty();
            let guessed = if !single_file {
                match source_columns::register_by_name(ctx, name, source, url, compression, called)
                    .await?
                {
                    Folder::Registered => return Ok(false),
                    Folder::OneTable(schema) => schema,
                }
            } else if is_declared {
                let listing =
                    options.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
                let (state, location) = (ctx.state(), ListingTableUrl::parse(url)?);
                let schema = listing.infer_schema(&state, &location).await?;
                Some(Arc::unwrap_or_clone(schema))
            } else {
                None
            };
            let declared = |guessed| source_columns::declared_schema(name, source, guessed);
            let schema = guessed.as_ref().map(declared).transpose()?;
            register_table(ctx, name, url, wanted, options, schema.as_ref()).await?
        }
        SourceFormat::Json => {
            // Always: DataFusion infers from the first 1,000 rows of the whole
            // folder, so it can miss a later file's types and columns.
            let found = match single_file {
                true => json_source::of_file(ctx, name, source, url, compression).await?,
                false => source_columns::folder_schema(ctx, name, source, url, compression).await?,
            };
            let options = JsonReadOptions::default()
                .file_compression_type(compression.to_file_compression())
                .file_extension(extension)
                .newline_delimited(!found.as_ref().is_some_and(|found| found.is_array));
            let declared =
                |found: Found| source_columns::declared_schema(name, source, &found.schema);
            let schema = found.map(declared).transpose()?;
            register_table(ctx, name, url, wanted, options, schema.as_ref()).await?
        }
        SourceFormat::Arrow => {
            if url.starts_with(&Scheme::Azure.store_url("")) {
                arrow_source::read_files_whole(ctx);
            }
            let schema = if single_file {
                Some(Arc::unwrap_or_clone(arrow_source::of_file(ctx, url).await?))
            } else {
                match source_columns::register_by_name(ctx, name, source, url, compression, called)
                    .await?
                {
                    Folder::Registered => return Ok(false),
                    Folder::OneTable(schema) => schema,
                }
            };
            let options = ArrowReadOptions {
                file_extension: extension,
                ..Default::default()
            };
            register_table(ctx, name, url, wanted, options, schema.as_ref()).await?
        }
        SourceFormat::Excel | SourceFormat::Fixed | SourceFormat::Xml => {
            unreachable!("not read here")
        }
    }
    Ok(true)
}
