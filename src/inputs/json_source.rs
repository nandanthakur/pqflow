//! The columns of a JSON file, in an order that every build agrees on.
//!
//! DataFusion takes a row's columns in the order `serde_json` keeps an object's
//! keys: by name, unless something in the build turns on its `preserve_order`,
//! as the `substrait` feature does. Then they come in the order of the file, so
//! the same project would write its columns differently from one build to the
//! next. The schema is therefore inferred here, as DataFusion does it, but from
//! rows whose keys are sorted first.
//!
//! Tests: `json_columns_have_the_same_order_in_every_build` in `tests/it/formats.rs`.

use crate::project::config::Compression;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::json::reader::{infer_json_schema_from_iterator, ValueIter};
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
    let sorted = rows.map(|row| {
        row.map(|mut row| {
            row.sort_all_objects();
            row
        })
    });
    Ok(Arc::new(infer_json_schema_from_iterator(sorted)?))
}
