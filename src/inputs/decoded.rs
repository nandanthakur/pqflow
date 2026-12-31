//! CSV and JSON files that aren't UTF-8 (`encoding`).
//!
//! DataFusion reads only UTF-8. So the files are decoded when their source is opened, into a
//! store in memory, and the source is read from there as if it had been UTF-8 all along: the
//! types of the columns, files that differ and the rest work the same.
//!
//! Tests: `tests/it/encodings.rs`.

use crate::inputs::file_names::Files;
use crate::project::config::{Compression, Encoding, FileSource};
use crate::storage::folder_files::{list, url_of};
use crate::storage::location::below;
use datafusion::common::plan_err;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::io::{Cursor, Read};
use std::sync::Arc;

/// Larger files are refused, as all of a source's text is in memory at once.
const MAX_BYTES: u64 = 500 * 1024 * 1024;

/// Where the decoded files are, a folder for each source.
const STORE: &str = "decoded://files";

/// A source as it is read once its files are decoded.
pub(crate) struct Decoded {
    pub(crate) source: FileSource,
    pub(crate) url: String,
    /// Under the names that the files have where they came from.
    pub(crate) files: Files,
}

pub(crate) async fn decode(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    encoding: Encoding,
    compression: Compression,
    url: &str,
    single_file: bool,
) -> Result<Decoded> {
    let root = ListingTableUrl::parse(url)?;
    let from = ctx.runtime_env().object_store(&root)?;
    let metas = match single_file {
        true => vec![from.head(root.prefix()).await?],
        false => list(ctx, &root).await?,
    };
    let to = store(ctx)?;
    let folder = Path::from_iter([name]);
    let mut total = 0;
    for meta in metas {
        let place = below(&meta.location, root.prefix());
        if !single_file && !source.reads(&place) {
            continue;
        }
        let path = format!(
            "{}/{}",
            root.object_store().as_str().trim_end_matches('/'),
            meta.location
        );
        let bytes = from.get(&meta.location).await?.bytes().await?;
        let reader = compression
            .to_file_compression()
            .convert_read(Cursor::new(bytes))?;
        let mut content = Vec::new();
        // One more than is allowed, to tell.
        reader
            .take(MAX_BYTES + 1 - total)
            .read_to_end(&mut content)?;
        total += content.len() as u64;
        if total > MAX_BYTES {
            return plan_err!(
                "{path}: a source with an encoding is decoded in memory, so {} MB of text is the \
                 most pqflow opens. Convert the files to UTF-8 instead",
                MAX_BYTES / (1024 * 1024)
            );
        }
        let text = encoding
            .decode(&content)
            .or_else(|e| plan_err!("{path} {e}"))?;
        let decoded = match single_file {
            true => folder.clone(),
            // The rest of the reading looks for the names of files that aren't compressed.
            false => {
                let place = place
                    .strip_suffix(compression.extension())
                    .unwrap_or(&place);
                Path::parse(format!("{folder}/{place}"))?
            }
        };
        to.put(&decoded, text.into_bytes().into()).await?;
    }
    let files = match single_file {
        true => Files::new(&root, true),
        false => Files::without(compression.extension(), folder.clone()),
    };
    let url = url_of(
        &ListingTableUrl::parse(format!("{STORE}/"))?,
        folder.as_ref(),
    );
    Ok(Decoded {
        source: FileSource {
            compression: Some(Compression::None),
            encoding: None,
            ..source.clone()
        },
        url: if single_file { url } else { format!("{url}/") },
        files,
    })
}

/// The store in memory of `ctx`, made for the first source that needs it.
fn store(ctx: &SessionContext) -> Result<Arc<dyn ObjectStore>> {
    let url = ListingTableUrl::parse(format!("{STORE}/"))?;
    if let Ok(store) = ctx.runtime_env().object_store(&url) {
        return Ok(store);
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    ctx.register_object_store(url.object_store().as_ref(), Arc::clone(&store));
    Ok(store)
}
