//! The files of a folder, each with the schema it has on its own. What the files are for, and
//! what to do when they disagree, is up to the caller.

use crate::storage::folder_files::{read_files, url_of};
pub(crate) use crate::storage::known_columns::Found;
use crate::storage::known_columns::KnownFolder;
use crate::util::requests::in_order;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::{ObjectMeta, ObjectStore};
use std::future::Future;
use std::sync::Arc;

/// One file of a folder: where to read it and the schema it has on its own.
pub(crate) struct FileSchema {
    pub(crate) path: String,
    pub(crate) url: String,
    pub(crate) schema: SchemaRef,
    pub(crate) size: u64,
    /// JSON only: one array, not a line for each row.
    pub(crate) is_array: bool,
}

/// `format_schemas` of a Parquet folder, with the session's read options.
pub(crate) async fn parquet_file_schemas(
    ctx: &SessionContext,
    url: &str,
    all_files: bool,
) -> Result<Vec<FileSchema>> {
    let options = ctx.state().default_table_options().parquet.clone();
    let format = ParquetFormat::default().with_options(options);
    // Its footer is a small part of a file, and is needed for the statistics too.
    format_schemas(ctx, url, all_files, ".parquet", None, &format).await
}

/// `file_schemas`, as DataFusion infers them for `format`.
pub(crate) async fn format_schemas(
    ctx: &SessionContext,
    url: &str,
    all_files: bool,
    suffix: &str,
    kind: Option<&str>,
    format: &dyn FileFormat,
) -> Result<Vec<FileSchema>> {
    let state = &ctx.state();
    file_schemas(
        ctx,
        url,
        all_files,
        suffix,
        kind,
        |store, meta| async move {
            let object = std::slice::from_ref(&meta);
            format.infer_schema(state, &store, object).await
        },
    )
    .await
}

/// The files of the folder `url` that a source reads and that end in `suffix`, in path
/// order, each with the schema `read` finds in it alone. `kind` is what the schema depends on
/// beside the file, such as the delimiter: with it, a remote file that a run has read before
/// isn't read again (`known_columns`). `all_files` is for `folder_files::list`.
pub(crate) async fn file_schemas<F, T>(
    ctx: &SessionContext,
    url: &str,
    all_files: bool,
    suffix: &str,
    kind: Option<&str>,
    read: impl Fn(Arc<dyn ObjectStore>, ObjectMeta) -> F,
) -> Result<Vec<FileSchema>>
where
    F: Future<Output = Result<T>>,
    T: Into<Found>,
{
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let metas = read_files(ctx, &table_url, all_files, suffix).await?;
    let store_url = table_url.object_store();
    let root = store_url.as_str().trim_end_matches('/');
    let is_remote = ["s3", "gs", "az"].contains(&table_url.scheme());
    let known = match kind.filter(|_| is_remote) {
        Some(kind) => KnownFolder::open(ctx, &format!("{url} {suffix}"), kind).await,
        None => None,
    };
    let files = metas.into_iter().map(|meta| {
        let found = match known.as_ref().and_then(|known| known.get(&meta)) {
            Some(found) => Ok(found),
            None => Err(read(Arc::clone(&store), meta.clone())),
        };
        async move {
            let found = match found {
                Ok(known) => known,
                Err(reading) => reading.await?.into(),
            };
            Ok::<_, DataFusionError>((meta, found))
        }
    });
    let files: Vec<(ObjectMeta, Found)> = in_order(files.collect()).try_collect().await?;
    if let Some(known) = &known {
        known.save(ctx, &files).await;
    }
    let files = files.into_iter().map(|(meta, found)| FileSchema {
        path: format!("{root}/{}", meta.location),
        url: url_of(&table_url, meta.location.as_ref()),
        schema: found.schema,
        size: meta.size,
        is_array: found.is_array,
    });
    Ok(files.collect())
}
