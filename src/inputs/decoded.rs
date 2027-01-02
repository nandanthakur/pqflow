//! CSV and JSON files that aren't UTF-8 (`encoding`), JSON files with a byte order mark, and files
//! that are no table as they are (`lines`, `xml`).
//!
//! DataFusion reads only UTF-8, and JSON only without a mark. So the files are decoded when their source is opened, into a
//! store in memory, and the source is read from there as if it had been UTF-8 all along: the
//! types of the columns, files that differ and the rest work the same.
//!
//! Tests: `tests/it/encodings.rs`.

use crate::inputs::file_names::Files;
use crate::inputs::json_source::MARK;
use crate::inputs::{lines, xml};
use crate::project::config::{Compression, Encoding, FileSource, Layout, SourceFormat};
use crate::storage::folder_files::{list, url_of};
use crate::storage::location::below;
use datafusion::common::plan_err;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashMap;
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
    encoding: Option<Encoding>,
    compression: Compression,
    url: &str,
    single_file: bool,
) -> Result<Decoded> {
    let root = ListingTableUrl::parse(url)?;
    let from = ctx.runtime_env().object_store(&root)?;
    let metas = match single_file {
        true => vec![from.head(root.prefix()).await?],
        false => list(ctx, &root, source.all_files, |file| source.reads(file)).await?,
    };
    let to = store(ctx)?;
    let folder = Path::from_iter([name]);
    let mut total = 0;
    let mut before = HashMap::new();
    for meta in metas {
        let place = below(&meta.location, root.prefix());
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
                "{path}: a source with an encoding, with settings for its lines, of XML, or of JSON with a \
                 byte order mark is decoded in memory, so {} MB of text is the most pqflow opens. \
                 Convert the files to clean UTF-8 without a mark instead",
                MAX_BYTES / (1024 * 1024)
            );
        }
        let encoding = match (encoding, &source.layout.xml) {
            (None, Some(_)) => xml::encoding(&content),
            (encoding, _) => Ok(encoding),
        };
        let encoding = encoding.or_else(|e| plan_err!("{path} {e}"))?;
        let text = match encoding {
            Some(encoding) => encoding.decode(&content),
            None => without_mark(content),
        };
        let text = text.and_then(|text| match &source.layout.xml {
            Some(rows) => xml::table(&text, rows),
            None if source.layout.is_plain() => Ok(text),
            None => lines::clean(&text, source),
        });
        let text = text.or_else(|e| plan_err!("{path} {e}"))?;
        let decoded = match single_file {
            true => folder.clone(),
            // The rest of the reading looks for the names of files that aren't compressed.
            false => {
                let plain = place.strip_suffix(compression.extension());
                let plain = plain.unwrap_or(&place);
                let format = decoded_format(source.format);
                let extension = match source.files.is_some() || format != source.format {
                    true => format.extensions()[0],
                    false => "",
                };
                Path::parse(format!("{folder}/{plain}{extension}"))?
            }
        };
        before.insert(decoded.clone(), place);
        to.put(&decoded, text.into_bytes().into()).await?;
    }
    let files = match single_file {
        true => Files::new(&root, true),
        false => Files::renamed(folder.clone(), before),
    };
    let url = url_of(
        &ListingTableUrl::parse(format!("{STORE}/"))?,
        folder.as_ref(),
    );
    Ok(Decoded {
        source: FileSource {
            compression: Some(Compression::None),
            encoding: None,
            files: None,
            format: decoded_format(source.format),
            layout: Layout::default(),
            ..source.clone()
        },
        url: if single_file { url } else { format!("{url}/") },
        files,
    })
}

/// Whether the files at `url` are decoded ones.
pub(crate) fn is_decoded(url: &str) -> bool {
    url.starts_with(STORE)
}

/// What a file is once it is decoded: XML and those with fixed columns are CSV then.
fn decoded_format(format: SourceFormat) -> SourceFormat {
    match format {
        SourceFormat::Fixed | SourceFormat::Xml => SourceFormat::Csv,
        format => format,
    }
}

/// UTF-8 as it is, without the mark that may be before it.
fn without_mark(content: Vec<u8>) -> std::result::Result<String, String> {
    let text = String::from_utf8(content).map_err(|e| format!("is not UTF-8: {e}"))?;
    match text.strip_prefix(MARK) {
        Some(rest) => Ok(rest.to_string()),
        None => Ok(text),
    }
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
