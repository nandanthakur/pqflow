//! The columns of a JSON file, in an order that every build agrees on.
//! See `util::json_columns` for why this isn't left to DataFusion. And whether the file
//! has a line for each row or is one array (`json_array`), which its first character says.
//!
//! Arrow's reader takes a number of more than 64 bits for a double, and one in a column with a
//! declared type for what the type makes of it, without an error. `check_values` finds both.
//!
//! Tests: `json_columns_have_the_same_order_in_every_build` in `tests/it/formats.rs`,
//! `tests/it/json_columns.rs`, `tests/it/json_declared_columns.rs` and `tests/it/json_arrays.rs`.

use crate::events::event::Events;
use crate::inputs::arrow_source::read_files_whole;
use crate::inputs::json_array::Lines;
use crate::project::config::{Compression, FileSource};
use crate::storage::file_schemas::{FileSchema, Found};
use crate::util::json_columns::{self, Values};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::plan_err;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt};
use std::collections::BTreeSet;
use std::fmt;
use std::io::{self, BufRead, BufReader, Cursor, Read};
use std::sync::Arc;

/// The columns of the single file `url`, or `None` when it is missing or empty,
/// which is left to DataFusion.
pub(crate) async fn of_file(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    compression: Compression,
) -> Result<Option<Found>> {
    let address = url;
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
            check_values(ctx, name, source, [(address, found.schema.as_ref())])?;
            let found = Found {
                schema: Arc::new(json_columns::without_values(&found.schema)),
                ..found
            };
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
        GetResultPayload::File(file, _) => Box::new(file),
        GetResultPayload::Stream(_) => Box::new(Cursor::new(object.bytes().await?)),
    };
    // All of the file is read, so away from the threads that everything else waits on.
    let reading = tokio::task::spawn_blocking(move || columns(content, compression));
    let found = reading
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
    found.map_err(|e| e.context(format!("reading {}", meta.location)))
}

fn columns(content: Box<dyn Read + Send>, compression: Compression) -> Result<Found> {
    let content = compression.to_file_compression().convert_read(content)?;
    let mut content = BufReader::new(content);
    if content.fill_buf()?.starts_with(MARK.as_bytes()) {
        return Err(DataFusionError::External(Box::new(Marked)));
    }
    let is_array = starts_with_bracket(&mut content)?;
    let schema = match is_array {
        true => json_columns::infer_with_values(BufReader::new(Lines::new(content))),
        false => json_columns::infer_with_values(content),
    };
    Ok(Found {
        schema: Arc::new(schema?),
        is_array,
    })
}

/// The byte order mark that programs on Windows put before the text of a file.
pub(crate) const MARK: &str = "\u{feff}";

/// DataFusion's reader takes the mark for a part of the JSON, so the file has to be read without.
#[derive(Debug)]
struct Marked;

impl fmt::Display for Marked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the file starts with a byte order mark")
    }
}

impl std::error::Error for Marked {}

/// Whether reading a source failed for such a mark.
pub(crate) fn is_marked(error: &DataFusionError) -> bool {
    match error.find_root() {
        DataFusionError::External(e) => e.is::<Marked>(),
        _ => false,
    }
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

/// Refuses a declared type that would change a value of these files, and warns of numbers that lose
/// digits as their column has none. `files` are their paths and schemas.
pub(crate) fn check_values<'a>(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    files: impl IntoIterator<Item = (&'a str, &'a Schema)>,
) -> Result<()> {
    let mut long = BTreeSet::new();
    for (path, schema) in files {
        for field in schema.fields() {
            let (column, values) = (field.name(), Values::of(field));
            let Some(data_type) = source.columns.get(column) else {
                if values.has_long() && long.insert(column) {
                    Events::of(ctx).warn(long_numbers(name, field, path));
                }
                continue;
            };
            let (declared, wrong) = match data_type {
                DataType::Int64 if values.has_decimals() => {
                    ("bigint", "numbers with decimals; declare decimal or double")
                }
                DataType::Timestamp(..) if values.has_numbers() => (
                    "timestamp",
                    "numbers; declare bigint and convert them in the model",
                ),
                DataType::Date32 if values.has_numbers() => (
                    "date",
                    "numbers; declare bigint and convert them in the model",
                ),
                DataType::Utf8 if values.has_other_than_text() => (
                    "text",
                    "values that aren't in quotes; declare the type that they have",
                ),
                _ => continue,
            };
            return plan_err!(
                "source '{name}' column '{column}' is declared {declared}, but has {wrong} ({path})"
            );
        }
    }
    Ok(())
}

fn long_numbers(name: &str, field: &Field, path: &str) -> String {
    let column = field.name();
    // What is inside an object or a list can't be declared.
    let declare = match field.data_type().is_nested() {
        true => String::new(),
        false => {
            format!("; declare it to keep them: columns = {{ {column} = \"decimal(38, 0)\" }}")
        }
    };
    format!(
        "source '{name}' column '{column}' has whole numbers of more than 64 bits, which are read \
         as DOUBLE and lose digits ({path}){declare}"
    )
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
