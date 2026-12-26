//! The types of a model's partition columns. Their values are only in the
//! directory names, which are text, so every file pqflow writes records the
//! types in its own metadata. That keeps them with the data through snapshots,
//! rollbacks, compaction and copies, and without the run state.

use crate::project::dag::Model;
use crate::storage::location::Location;
use crate::storage::parquet_footer::read_footer;
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::config::TableParquetOptions;
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::prelude::SessionContext;
use object_store::ObjectMeta;
use std::collections::BTreeMap;
use std::time::SystemTime;

/// The key in a file's metadata: a JSON object of column name to Arrow type.
const KEY: &str = "pqflow.partition_types";

/// The types whose text in a directory name reads back as the same value.
fn is_recorded(t: &DataType) -> bool {
    t.is_integer() || matches!(t, DataType::Boolean | DataType::Date32)
}

/// Have the files written with `parquet` record the partition column types of
/// `schema`. Text is not recorded: it is what an unrecorded column reads as.
pub(crate) fn record(
    parquet: &mut TableParquetOptions,
    model: &Model,
    schema: &DFSchema,
) -> Result<()> {
    let types: BTreeMap<&str, String> = model
        .partition_by
        .iter()
        .filter_map(|c| {
            let field = schema.field_with_unqualified_name(c).ok()?;
            is_recorded(field.data_type()).then(|| (c.as_str(), field.data_type().to_string()))
        })
        .collect();
    if !types.is_empty() {
        let types = serde_json::to_string(&types)?;
        parquet
            .key_value_metadata
            .insert(KEY.to_string(), Some(types));
    }
    Ok(())
}

/// One file of an output, to pick the newest of.
pub(crate) struct OutputFile {
    location: Location,
    modified: SystemTime,
    size: u64,
}

impl OutputFile {
    pub(crate) fn new(location: Location, meta: &ObjectMeta) -> Self {
        Self {
            location,
            modified: meta.last_modified.into(),
            size: meta.size,
        }
    }
}

/// The partition columns of a model's output with the types to read them as.
pub(crate) async fn read(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
) -> Result<Vec<(String, DataType)>> {
    if model.partition_by.is_empty() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    if out.local_path().is_some() {
        for location in out.files(ctx).await? {
            let Some(path) = location.local_path() else {
                continue;
            };
            let metadata =
                std::fs::metadata(path).with_context(|| format!("reading {}", path.display()))?;
            files.push(OutputFile {
                modified: metadata.modified()?,
                size: metadata.len(),
                location,
            });
        }
    } else {
        let objects = out.object_metas(ctx).await?;
        files.extend(
            objects
                .into_iter()
                .map(|(location, meta)| OutputFile::new(location, &meta)),
        );
    }
    of_newest(ctx, model, files).await
}

/// `read`, for an output whose files are known. The newest file decides: an
/// append that would change a type is refused, so an older file can only
/// differ by coming from a version that recorded none.
pub(crate) async fn of_newest(
    ctx: &SessionContext,
    model: &Model,
    files: Vec<OutputFile>,
) -> Result<Vec<(String, DataType)>> {
    let newest = files
        .into_iter()
        .filter(|f| f.size > 0 && f.location.url().ends_with(".parquet"))
        .max_by_key(|f| (f.modified, f.location.url()));
    let recorded = match newest {
        Some(file) if !model.partition_by.is_empty() => recorded_in(ctx, &file)
            .await
            .with_context(|| format!("reading the partition types in {}", file.location))?,
        _ => BTreeMap::new(),
    };
    Ok(model
        .partition_by
        .iter()
        .map(|c| {
            let recorded = recorded.get(c).and_then(|t| t.parse().ok());
            let data_type = recorded.filter(is_recorded).unwrap_or(DataType::Utf8);
            (c.clone(), data_type)
        })
        .collect())
}

async fn recorded_in(ctx: &SessionContext, file: &OutputFile) -> Result<BTreeMap<String, String>> {
    let footer = read_footer(ctx, &file.location, file.size, PageIndexPolicy::Skip).await?;
    let metadata = footer.file_metadata().key_value_metadata();
    let types = metadata
        .and_then(|kv| kv.iter().find(|kv| kv.key == KEY))
        .and_then(|kv| kv.value.as_deref());
    Ok(types.map_or_else(|| Ok(BTreeMap::new()), serde_json::from_str)?)
}
