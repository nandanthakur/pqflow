//! Registering the config's sources as tables, whatever their kind or format.

use crate::arrow_source;
use crate::config::{Compression, Config, FileSource, MemoryLimit, SourceFormat};
use crate::database;
use crate::excel;
use crate::location::{list_meta, register_object_stores, Location, Scheme};
use crate::output_paths::output_root;
use crate::session::session_with;
use crate::source_columns::{self, Folder};
use anyhow::{bail, Context, Result};
use datafusion::datasource::file_format::options::ArrowReadOptions;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::DataFusionError;
use datafusion::prelude::*;
use std::path::Path;
use std::sync::Arc;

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

/// Where each source's files are. A table on a server and a sheet have none.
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

/// A SessionContext with object stores for every bucket in the config and
/// every source registered but the sheets: `sheet_source` registers those when
/// something reads them.
pub(crate) async fn context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    limited_context(project, cfg, None).await
}

pub(crate) async fn limited_context(
    project: &Path,
    cfg: &Config,
    limit: Option<&MemoryLimit>,
) -> Result<SessionContext> {
    let ctx = limited_base_context(project, cfg, limit)?;
    for (name, database) in cfg.sources.databases() {
        database::register(&ctx, project, name, database)
            .await
            .with_context(|| format!("registering source '{name}'"))?;
    }
    for (name, file) in cfg.sources.files() {
        let loc =
            Location::parse(project, &file.path).with_context(|| format!("source '{name}'"))?;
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
        register_file(&ctx, name, file, &loc.url(), single_file)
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
