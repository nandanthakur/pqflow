//! The columns of a JSON file, in an order that every build agrees on.
//! See `util::json_columns` for why the order isn't left to DataFusion.
//!
//! Tests: `json_columns_have_the_same_order_in_every_build` in `tests/it/formats.rs`.

use crate::project::config::Compression;
use crate::util::json_columns;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::json::reader::ValueIter;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt};
use std::io::{BufReader, Cursor, Read};
use std::sync::Arc;

/// The schema of the single file `url`, or `None` when it is missing or empty,
/// which is left to DataFusion.
pub(crate) async fn of_file(
    ctx: &SessionContext,
    url: &str,
    compression: Compression,
) -> Result<Option<SchemaRef>> {
    let url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&url)?;
    let files: Vec<ObjectMeta> = url
        .list_all_files(&ctx.state(), store.as_ref(), "")
        .await?
        .try_collect()
        .await?;
    match files.iter().find(|file| file.size > 0) {
        Some(file) => Ok(Some(of_object(&store, file, compression).await?)),
        None => Ok(None),
    }
}

pub(crate) async fn of_object(
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    compression: Compression,
) -> Result<SchemaRef> {
    let object = store.get(&meta.location).await?;
    let content: Box<dyn Read + Send> = match object.payload {
        // Read only as far as the rows below need.
        GetResultPayload::File(file, _) => Box::new(file),
        GetResultPayload::Stream(_) => Box::new(Cursor::new(object.bytes().await?)),
    };
    let content = compression.to_file_compression().convert_read(content)?;
    let rows = ValueIter::new(
        BufReader::new(content),
        Some(DEFAULT_SCHEMA_INFER_MAX_RECORD),
    );
    Ok(Arc::new(json_columns::infer(rows)?))
}
