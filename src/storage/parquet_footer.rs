//! Reading a Parquet file's footer, local or remote, without a data page.

use crate::storage::location::Location;
use anyhow::{Context, Result};
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;

/// What is fetched from the end of a remote file first; most footers fit.
pub(crate) const FIRST_READ_BYTES: u32 = 64 * 1024;

/// The footer of one file of `size` bytes, and its page index if asked for.
pub(crate) async fn read_footer(
    ctx: &SessionContext,
    file: &Location,
    size: u64,
    page_index: PageIndexPolicy,
) -> Result<ParquetMetaData> {
    let mut reader = ParquetMetaDataReader::new().with_page_index_policy(page_index);
    match file {
        Location::Local(path) => {
            let handle =
                std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
            Ok(reader.parse_and_finish(&handle)?)
        }
        Location::Remote { key, .. } => {
            let (store, _) = file.store(ctx)?;
            // As listed, so a partition value is already percent-encoded.
            let key = ObjectPath::parse(key)?;
            let mut tail = u64::from(FIRST_READ_BYTES).min(size);
            loop {
                let bytes = store.get_range(&key, size - tail..size).await?;
                match reader.try_parse_sized(&bytes, size) {
                    // Never larger than the file: that is an error of its own.
                    Err(ParquetError::NeedMoreData(needed)) if needed as u64 > tail => {
                        tail = needed as u64;
                    }
                    result => break result?,
                }
            }
            Ok(reader.finish()?)
        }
    }
}
