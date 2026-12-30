//! The files of a folder, each with the schema it has on its own. What the files are for, and
//! what to do when they disagree, is up to the caller.

use crate::storage::folder_files::{read_files, url_of};
use crate::util::requests::in_order;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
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

/// What `file_schemas` is told about a file.
pub(crate) struct Found {
    pub(crate) schema: SchemaRef,
    pub(crate) is_array: bool,
}

impl From<SchemaRef> for Found {
    fn from(schema: SchemaRef) -> Self {
        Self {
            schema,
            is_array: false,
        }
    }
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

/// The files of the folder `url` that a source reads and that end in `suffix`, in path
/// order, each with the schema `read` finds in it alone.
pub(crate) async fn file_schemas<F, T>(
    ctx: &SessionContext,
    url: &str,
    suffix: &str,
    read: impl Fn(Arc<dyn ObjectStore>, ObjectMeta) -> F,
) -> Result<Vec<FileSchema>>
where
    F: Future<Output = Result<T>>,
    T: Into<Found>,
{
    let table_url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&table_url)?;
    let metas = read_files(ctx, &table_url, suffix).await?;
    let store_url = table_url.object_store();
    let root = store_url.as_str().trim_end_matches('/');
    let files = metas.into_iter().map(|meta| {
        let path = format!("{root}/{}", meta.location);
        let url = url_of(&table_url, meta.location.as_ref());
        let size = meta.size;
        let found = read(Arc::clone(&store), meta);
        async move {
            let Found { schema, is_array } = found.await?.into();
            Ok(FileSchema {
                path,
                url,
                schema,
                size,
                is_array,
            })
        }
    });
    in_order(files.collect()).try_collect().await
}
