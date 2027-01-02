//! Checks on a model's columns before its rows are written, so a bad setting or a
//! changed schema fails while the old output is still in place.
//!
//! `on_schema_change = "append_new_columns"`, or `"widen"`, lets an append add columns, and needs
//! nothing else: DataFusion merges the schemas of a directory's files, so the older
//! files read as NULL there.

use crate::outputs::output::Output;
use crate::project::config::OnSchemaChange;
use crate::project::dag::Model;
use crate::project::settings::{Encoding, Materialization};
use crate::util::column_types::{comparable, portable_type};
use anyhow::{bail, Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::parquet::arrow::ArrowSchemaConverter;
use datafusion::parquet::basic::Type as ParquetType;
use datafusion::prelude::*;
use std::collections::BTreeMap;

/// The setting that makes a model's one partition column a date, if any.
pub(crate) fn date_setting(model: &Model) -> Option<&'static str> {
    match (model.lookback_days, &model.refresh) {
        (Some(_), _) => Some("lookback"),
        (None, Some(_)) => Some("refresh"),
        (None, None) => None,
    }
}

/// Bloom filter columns must be columns of the output, so not a partition column.
pub(crate) fn check_bloom_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let Some(columns) = &model.parquet.bloom_filter_columns else {
        return Ok(());
    };
    for c in columns {
        if model.partition_by.contains(c) {
            bail!(
                "model '{}' sets bloom_filter_columns '{c}', which is a partition_by column and \
                 is not written to the files",
                model.name
            );
        }
        if df.schema().field_with_unqualified_name(c).is_err() {
            bail!(
                "model '{}' sets bloom_filter_columns '{c}', which is not one of its columns",
                model.name
            );
        }
    }
    Ok(())
}

/// Encoded columns must be flat columns of the output whose Parquet type
/// takes the encoding.
pub(crate) fn check_parquet_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let Some(encodings) = &model.parquet.encodings else {
        return Ok(());
    };
    let name = &model.name;
    let schema = df.schema().as_arrow();
    let descriptor = ArrowSchemaConverter::new()
        .convert(schema)
        .with_context(|| format!("model '{name}': converting its columns to Parquet types"))?;
    let types = descriptor.root_schema().get_fields();
    for (column, encoding) in encodings {
        if model.partition_by.contains(column) {
            bail!(
                "model '{name}' sets encodings for '{column}', which is a partition_by column \
                 and is not written to the files"
            );
        }
        let Ok(index) = schema.index_of(column) else {
            bail!("model '{name}' sets encodings for '{column}', which is not one of its columns");
        };
        if schema.field(index).data_type().is_nested() {
            bail!(
                "model '{name}' sets encodings for '{column}', which is a nested column; \
                 encodings apply to flat columns only"
            );
        }
        let physical = types[index].get_physical_type();
        let allowed: &[ParquetType] = match encoding {
            Encoding::Plain => &ALL_PARQUET_TYPES,
            Encoding::Dictionary => &ALL_PARQUET_TYPES[1..],
            Encoding::DeltaBinaryPacked => &[ParquetType::INT32, ParquetType::INT64],
            Encoding::DeltaLengthByteArray => &[ParquetType::BYTE_ARRAY],
            Encoding::DeltaByteArray => {
                &[ParquetType::BYTE_ARRAY, ParquetType::FIXED_LEN_BYTE_ARRAY]
            }
            Encoding::ByteStreamSplit => &[
                ParquetType::FLOAT,
                ParquetType::DOUBLE,
                ParquetType::INT32,
                ParquetType::INT64,
                ParquetType::FIXED_LEN_BYTE_ARRAY,
            ],
        };
        if !allowed.contains(&physical) {
            let list: Vec<String> = allowed.iter().map(|t| t.to_string()).collect();
            bail!(
                "model '{name}' sets encoding '{}' for '{column}', a {physical} column; that \
                 encoding supports {}",
                encoding.name(),
                list.join(", ")
            );
        }
    }
    Ok(())
}

/// Parquet physical types, BOOLEAN first: it is the one a dictionary can't hold.
const ALL_PARQUET_TYPES: [ParquetType; 8] = [
    ParquetType::BOOLEAN,
    ParquetType::INT32,
    ParquetType::INT64,
    ParquetType::INT96,
    ParquetType::FLOAT,
    ParquetType::DOUBLE,
    ParquetType::BYTE_ARRAY,
    ParquetType::FIXED_LEN_BYTE_ARRAY,
];

/// Partition and watermark columns must be among the model's columns.
pub(crate) fn check_columns(model: &Model, df: &DataFrame) -> Result<()> {
    let columns: Vec<&str> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let missing = |c: &String| !columns.contains(&c.as_str());
    let not_a_column = |verb: &str, c: &str| {
        anyhow::anyhow!(
            "model '{}' {verb} '{c}', which is not one of its columns ({})",
            model.name,
            columns.join(", ")
        )
    };
    if let Some(k) = model.sort_by.iter().find(|k| missing(&k.column)) {
        return Err(not_a_column("sorts by", &k.column));
    }
    if let Some(c) = model.partition_by.iter().find(|c| missing(c)) {
        return Err(not_a_column("partitions by", c));
    }
    if let Some(c) = model.keeps.iter().find(|c| missing(c)) {
        return Err(not_a_column(
            "reads a source whose each keeps the values of",
            c,
        ));
    }
    if let Some(c) = model.unique_key.iter().find(|c| missing(c)) {
        let e = not_a_column("uses unique_key", c);
        if !c.contains(',') {
            return Err(e);
        }
        let names: Vec<String> = c
            .split(',')
            .map(|name| format!("{:?}", name.trim()))
            .collect();
        bail!("{e}; for several columns write [{}]", names.join(", "));
    }
    if let Some(c) = model.history_of.iter().find(|c| missing(c)) {
        return Err(not_a_column("keeps the history of", c));
    }
    if let Materialization::Incremental { updated_at } = &model.materialization {
        if missing(updated_at) {
            bail!(
                "model '{}' uses updated_at '{updated_at}', which is not one of its columns ({})",
                model.name,
                columns.join(", ")
            );
        }
    }
    if let Some(setting) = date_setting(model) {
        let [column] = model.partition_by.as_slice() else {
            bail!(
                "model '{}' sets {setting}, which needs exactly one partition_by column, got {}",
                model.name,
                model.partition_by.len()
            );
        };
        let field = df.schema().field_with_unqualified_name(column)?;
        if field.data_type() != &DataType::Date32 {
            bail!(
                "model '{}' sets {setting}, but partition column '{column}' is {}, not a date \
                 (Date32)",
                model.name,
                field.data_type()
            );
        }
    }
    Ok(())
}

/// An append must not change the output's columns: names and types must match
/// (order and nullability do not matter). A partition column stored as text,
/// as outputs from before `partition_types` have it, may take another type when
/// every partition reads as a value of it.
pub(crate) async fn check_append_schema(
    ctx: &SessionContext,
    output: &Output<'_>,
    new: &DataFrame,
) -> Result<()> {
    check_grown_schema(ctx, output, new, &Grown::new()).await
}

/// The columns of the output whose type grows first, with the new type: see `widen`.
pub(crate) type Grown = BTreeMap<String, DataType>;

/// `check_append_schema` for the output as it is once the columns `grown` have their new types.
pub(crate) async fn check_grown_schema(
    ctx: &SessionContext,
    output: &Output<'_>,
    new: &DataFrame,
    grown: &Grown,
) -> Result<()> {
    let (model, out) = (output.model, &output.location);
    let existing = output
        .read(ctx)
        .await
        .with_context(|| format!("reading the schema of model '{}'", model.name))?;
    let mut problems = Vec::new();
    for field in new.schema().fields() {
        match existing.schema().field_with_name(None, field.name()) {
            Err(_) if model.on_schema_change != OnSchemaChange::Fail => {}
            Ok(_) if grown.contains_key(field.name()) => {}
            Err(_) => problems.push(format!(
                "column '{}' is not in the existing output",
                field.name()
            )),
            Ok(old)
                if comparable(old.data_type()) != comparable(&portable_type(field.data_type()))
                    && !(model.partition_by.contains(field.name())
                        && old.data_type() == &DataType::Utf8
                        && all_read_as(&existing, field.name(), field.data_type()).await?) =>
            {
                problems.push(format!(
                    "column '{}' changed type from {} to {}",
                    field.name(),
                    old.data_type(),
                    portable_type(field.data_type())
                ));
            }
            Ok(_) => {}
        }
    }
    for field in existing.schema().fields() {
        if new.schema().field_with_name(None, field.name()).is_err() {
            problems.push(format!(
                "column '{}' is missing from the new rows",
                field.name()
            ));
        }
    }
    if !problems.is_empty() {
        // A refresh model is never rebuilt whole, so `--full-refresh` cannot fix it.
        let remedy = match model.refresh {
            Some(_) => format!("delete {out} to rebuild it"),
            None if model.keep_history => {
                format!("undo the change, or move {out} away to start a new history")
            }
            None if !model.full_refresh => format!(
                "undo the change, or {}run `pqflow run --select {} --full-refresh` to rebuild it \
                 from what the source still has",
                model.before_full_refresh(),
                model.name
            ),
            None => "run `pqflow run --full-refresh` to rebuild it".to_string(),
        };
        bail!(
            "model '{}' cannot append to its output: {}; {remedy}",
            model.name,
            problems.join("; ")
        );
    }
    Ok(())
}

/// Whether every value of the text column `column` casts to `data_type`.
async fn all_read_as(rows: &DataFrame, column: &str, data_type: &DataType) -> Result<bool> {
    let unreadable = ident(column)
        .is_not_null()
        .and(try_cast(ident(column), data_type.clone()).is_null());
    let found = rows.clone().filter(unreadable)?.limit(0, Some(1))?;
    Ok(found.count().await? == 0)
}
