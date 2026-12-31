//! Arrow sources on object storage: what DataFusion 56 gets wrong about them.
//!
//! The schema is read here, from each file's footer. DataFusion infers it from
//! the start of a remote file and expects it 8 bytes in, but arrow-rs (so
//! DataFusion too) pads the header to 64 bytes, and registering such a file
//! fails with "Unable to read IPC message schema". Given a schema, DataFusion
//! reads the rows of these files correctly, except as `read_files_whole` says.
//!
//! Tests: `tests/it/remote_arrow.rs`.

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::convert::try_fb_to_schema;
use datafusion::arrow::ipc::reader::read_footer_length;
use datafusion::arrow::ipc::root_as_footer;
use datafusion::catalog::Session;
use datafusion::datasource::file_format::arrow::ArrowFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use std::sync::Arc;

/// The footer's length and the closing magic, at the very end of a file.
const TRAILER: usize = 10;
/// Read from the end of a file first; it holds most footers whole.
const TAIL: u64 = 64 * 1024;

/// The schema of the single file `url`.
pub(crate) async fn of_file(ctx: &SessionContext, url: &str) -> Result<SchemaRef> {
    let url = ListingTableUrl::parse(url)?;
    let store = ctx.runtime_env().object_store(&url)?;
    let meta = store.head(url.prefix()).await?;
    of_object(&ctx.state(), &store, &meta).await
}

/// Stop `ctx` from splitting large files (over 10 MB) between threads. To read
/// part of an Arrow file DataFusion asks for "the last n bytes", which Azure
/// refuses, and a part of a JSON array it refuses itself. The setting is the
/// session's, so its other formats don't split either; separate files are still
/// read in parallel.
pub(crate) fn read_files_whole(ctx: &SessionContext) {
    let state = ctx.state_ref();
    let mut state = state.write();
    let options = state.config_mut().options_mut();
    options.optimizer.repartition_file_scans = false;
}

pub(crate) async fn of_object(
    state: &dyn Session,
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
) -> Result<SchemaRef> {
    let schema = match footer_schema(store, meta).await {
        // The stream format has no footer, and DataFusion reads its schema.
        Ok(None) => {
            let object = std::slice::from_ref(meta);
            ArrowFormat::default()
                .infer_schema(state, store, object)
                .await
        }
        Ok(Some(schema)) => Ok(schema),
        Err(e) => Err(e),
    };
    schema.map_err(|e| e.context(format!("reading the Arrow schema of {}", meta.location)))
}

/// `None` when the file does not end the way the IPC file format does.
async fn footer_schema(
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
) -> Result<Option<SchemaRef>> {
    if meta.size < TRAILER as u64 {
        return Ok(None);
    }
    // Ranges are counted from the start: Azure refuses "the last n bytes".
    let last = |n: u64| meta.size.saturating_sub(n)..meta.size;
    let mut tail = store.get_range(&meta.location, last(TAIL)).await?;
    let Some(trailer) = tail.last_chunk::<TRAILER>() else {
        return Ok(None);
    };
    let Ok(length) = read_footer_length(*trailer) else {
        return Ok(None);
    };
    let needed = length + TRAILER;
    if needed as u64 > meta.size {
        return Err(corrupt("its footer is longer than the file"));
    }
    if needed > tail.len() {
        tail = store.get_range(&meta.location, last(needed as u64)).await?;
    }
    let start = tail.len() - needed;
    let footer = root_as_footer(&tail[start..start + length])
        .map_err(|e| corrupt(&format!("its footer can't be read: {e}")))?;
    let schema = footer
        .schema()
        .ok_or_else(|| corrupt("its footer has no schema"))?;
    Ok(Some(Arc::new(try_fb_to_schema(schema)?)))
}

fn corrupt(reason: &str) -> DataFusionError {
    DataFusionError::Execution(format!("not a valid Arrow file: {reason}"))
}
