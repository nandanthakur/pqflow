//! The columns of a JSON file, in an order that every build agrees on.
//! See `util::json_columns` for why the order isn't left to DataFusion. And whether the file
//! has a line for each row or is one array (`json_array`), which its first character says.
//!
//! Tests: `json_columns_have_the_same_order_in_every_build` in `tests/it/formats.rs`, and
//! `tests/it/json_arrays.rs`.

use crate::inputs::arrow_source::read_files_whole;
use crate::inputs::json_array::Lines;
use crate::project::config::Compression;
use crate::storage::file_schemas::{FileSchema, Found};
use crate::util::json_columns;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::json::reader::ValueIter;
use datafusion::common::plan_err;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt};
use std::io::{self, BufRead, BufReader, Cursor, Read};
use std::sync::Arc;

/// The columns of the single file `url`, or `None` when it is missing or empty,
/// which is left to DataFusion.
pub(crate) async fn of_file(
    ctx: &SessionContext,
    url: &str,
    compression: Compression,
) -> Result<Option<Found>> {
    let url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&url)?;
    let files: Vec<ObjectMeta> = url
        .list_all_files(&ctx.state(), store.as_ref(), "")
        .await?
        .try_collect()
        .await?;
    match files.iter().find(|file| file.size > 0) {
        Some(file) => {
            let found = of_object(&store, file, compression).await?;
            if found.is_array {
                allow_arrays(ctx, file.size);
            }
            Ok(Some(found))
        }
        None => Ok(None),
    }
}

pub(crate) async fn of_object(
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    compression: Compression,
) -> Result<Found> {
    let object = store.get(&meta.location).await?;
    let content: Box<dyn Read + Send> = match object.payload {
        // Read only as far as the rows below need.
        GetResultPayload::File(file, _) => Box::new(file),
        GetResultPayload::Stream(_) => Box::new(Cursor::new(object.bytes().await?)),
    };
    let content = compression.to_file_compression().convert_read(content)?;
    let mut content = BufReader::new(content);
    let is_array = starts_with_bracket(&mut content)?;
    let schema = if is_array {
        let mut lines = BufReader::new(Lines::new(content));
        let schema = columns(&mut lines).and_then(|schema| {
            // To the end of the file, for the errors of `Lines`.
            io::copy(&mut lines, &mut io::sink())?;
            Ok(schema)
        });
        schema.map_err(|e| e.context(format!("reading {}", meta.location)))?
    } else {
        columns(content)?
    };
    Ok(Found { schema, is_array })
}

fn columns(lines: impl BufRead) -> Result<SchemaRef> {
    let rows = ValueIter::new(lines, Some(DEFAULT_SCHEMA_INFER_MAX_RECORD));
    Ok(Arc::new(json_columns::infer(rows)?))
}

/// Whether the first character is a `[`. Reads only the space before it.
fn starts_with_bracket(content: &mut impl BufRead) -> io::Result<bool> {
    loop {
        let bytes = content.fill_buf()?;
        let Some(first) = bytes.first() else {
            return Ok(false);
        };
        if !first.is_ascii_whitespace() {
            return Ok(*first == b'[');
        }
        content.consume(1);
    }
}

/// Whether the files of a folder are arrays. One table reads them all, so none may differ.
pub(crate) fn are_arrays(ctx: &SessionContext, name: &str, files: &[FileSchema]) -> Result<bool> {
    let first = |is_array: bool| files.iter().find(|file| file.is_array == is_array);
    match (first(true), first(false)) {
        (Some(array), Some(lines)) => plan_err!(
            "source '{name}' has files of two kinds: {} is one JSON array, and {} has a line for \
             each row; put them in two folders",
            array.path,
            lines.path
        ),
        (Some(_), None) => {
            allow_arrays(ctx, files.iter().map(|file| file.size).sum());
            Ok(true)
        }
        (None, _) => Ok(false),
    }
}

/// DataFusion splits files that together have this size, and refuses to do so with an array.
fn allow_arrays(ctx: &SessionContext, size: u64) {
    let least = ctx
        .copied_config()
        .options()
        .optimizer
        .repartition_file_min_size;
    if size >= least as u64 {
        read_files_whole(ctx);
    }
}
