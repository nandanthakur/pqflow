//! The files of a folder, each with the schema it has on its own. What the files are for, and
//! what to do when they disagree, is up to the caller.

use crate::storage::location::list_meta;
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
}

/// `format_schemas` of a Parquet folder, with the session's read options.
pub(crate) async fn parquet_file_schemas(
    ctx: &SessionContext,
    url: &str,
) -> Result<Vec<FileSchema>> {
    let options = ctx.state().default_table_options().parquet.clone();
    let format = ParquetFormat::default().with_options(options);
    format_schemas(ctx, url, ".parquet", &format).await
}

/// `file_schemas`, as DataFusion infers them for `format`.
pub(crate) async fn format_schemas(
    ctx: &SessionContext,
    url: &str,
    suffix: &str,
    format: &dyn FileFormat,
) -> Result<Vec<FileSchema>> {
    let state = &ctx.state();
    file_schemas(ctx, url, suffix, |store, meta| async move {
        let object = std::slice::from_ref(&meta);
        format.infer_schema(state, &store, object).await
    })
    .await
}

/// The non-empty files under `url` that end in `suffix`, in path order, each
/// with the schema `read` finds in it alone.
pub(crate) async fn file_schemas<F>(
    ctx: &SessionContext,
    url: &str,
    suffix: &str,
    read: impl Fn(Arc<dyn ObjectStore>, ObjectMeta) -> F,
) -> Result<Vec<FileSchema>>
where
    F: Future<Output = Result<SchemaRef>>,
{
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let mut metas = list_meta(&store, table_url.prefix())
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
    // An empty file has no schema to read.
    metas.retain(|meta| meta.size > 0 && meta.location.as_ref().ends_with(suffix));
    metas.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    let store_url = table_url.object_store();
    let root = store_url.as_str().trim_end_matches('/');
    let files = metas.into_iter().map(|meta| {
        let path = format!("{root}/{}", meta.location);
        let url = format!("{root}/{}", encode_path(meta.location.as_ref()));
        let schema = read(Arc::clone(&store), meta);
        async move {
            let schema = schema.await?;
            Ok(FileSchema { path, url, schema })
        }
    });
    in_order(files.collect()).try_collect().await
}

/// `path` as the path of a URL: each segment percent-encoded, so a `#`, `?`,
/// space or `%` in a file name stays part of the name.
fn encode_path(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            segment
                .bytes()
                .map(|b| match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                        (b as char).to_string()
                    }
                    _ => format!("%{b:02X}"),
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("/")
}
