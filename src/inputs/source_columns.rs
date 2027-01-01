//! The columns of a source folder whose files disagree: matched by name, with
//! whole numbers widened and any other type difference an error.
//!
//! DataFusion's Parquet and JSON readers match columns by name, so `folder_schema`
//! gives them one schema, and filters still reach the files. Its CSV and Arrow
//! readers take columns by position, so `register_by_name` reads each file on its own
//! and registers a view over them all.

use crate::inputs::file_names::{self, Files};
use crate::inputs::{arrow_source, json_source};
use crate::project::config::{Compression, FileSource, SourceFormat};
use crate::storage::file_schemas::{
    file_schemas, format_schemas, parquet_file_schemas, FileSchema, Found,
};
use crate::util::column_types::comparable;
use datafusion::arrow::array::{new_null_array, RecordBatch};
use datafusion::arrow::compute::cast as arrow_cast;
use datafusion::arrow::datatypes::{
    DataType, Field, Schema, SchemaRef, DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION,
};
use datafusion::common::{plan_err, Column, ScalarValue};
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::options::ArrowReadOptions;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
use datafusion::logical_expr::Expr;
use datafusion::prelude::*;
use std::sync::Arc;

/// How `register_by_name` left a folder.
pub(crate) enum Folder {
    /// Registered, because its files differ.
    Registered,
    /// Not registered: one table reads it. The schema its files share, or
    /// `None` when it has no files.
    OneTable(Option<Schema>),
}

/// Register the CSV or Arrow folder `url` as `name`, reading each file with its
/// own columns, when its files differ. DataFusion's readers for these formats
/// take columns by position, so one table over such files would swap values.
/// Registers nothing when the files agree (or there are fewer than two): the
/// caller then reads the folder as one table.
///
/// CSV with `has_header = false` stays positional, so files with different
/// column counts are an error.
pub(crate) async fn register_by_name(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    compression: Compression,
    called: &Files,
) -> Result<Folder> {
    let files = source_files(ctx, name, source, url, compression).await?;
    if files.len() < 2 {
        return one_table(&files);
    }
    if source.format == SourceFormat::Csv && !source.has_header {
        check_same_count(name, &files)?;
        return match source.columns.is_empty() {
            true => Ok(Folder::OneTable(None)),
            false => one_table(&files),
        };
    }
    // Files that agree in names, order and types are read as one listing table.
    let columns = |f: &FileSchema| -> Vec<(String, DataType)> {
        (f.schema.fields().iter())
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    };
    let first = columns(&files[0]);
    if files.iter().all(|f| columns(f) == first) {
        return one_table(&files);
    }
    let union = union_columns(name, &files)?;
    check_declared(name, source, &union)?;
    if let Some(column) = &source.file_name {
        file_names::check_is_new(name, column, union.iter().map(|f| f.name()))?;
    }
    let mut parts = Vec::with_capacity(files.len());
    for file in &files {
        let mut exprs = union
            .iter()
            .map(|field| {
                let (column, data_type) = (field.name(), field.data_type());
                Ok(match file.schema.field_with_name(column) {
                    Ok(own) if own.data_type() == data_type => {
                        Expr::Column(Column::new_unqualified(column))
                    }
                    Ok(_) => cast(
                        Expr::Column(Column::new_unqualified(column)),
                        data_type.clone(),
                    ),
                    Err(_) => lit(ScalarValue::try_from(data_type)?),
                }
                .alias(column))
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(column) = &source.file_name {
            let path = ListingTableUrl::parse(&file.url)?;
            exprs.push(lit(called.name(path.prefix())).alias(column));
        }
        let frame = read_file(ctx, source, file, compression).await?;
        parts.push(frame.select(exprs)?);
    }
    let mut parts = parts.into_iter();
    let mut frame = parts.next().expect("two or more files");
    for part in parts {
        frame = frame.union(part)?;
    }
    ctx.register_table(name, frame.into_view())?;
    Ok(Folder::Registered)
}

/// `guessed` with the types that the source declares.
fn with_declared(source: &FileSource, guessed: &Schema) -> Schema {
    let fields = guessed.fields().iter().map(|field| {
        let field = field.as_ref().clone();
        match source.columns.get(field.name()) {
            Some(data_type) => field.with_data_type(data_type.clone()),
            None => field,
        }
    });
    Schema::new(fields.collect::<Vec<_>>())
}

/// The columns of a CSV or JSON source that one table reads: those it declares, and the others as
/// `guessed` has them.
pub(crate) fn declared_schema(name: &str, source: &FileSource, guessed: &Schema) -> Result<Schema> {
    let schema = with_declared(source, guessed);
    let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    check_declared(name, source, &fields)?;
    Ok(schema)
}

/// A declared column that isn't there is misspelled, or its file has changed.
fn check_declared(name: &str, source: &FileSource, fields: &[Field]) -> Result<()> {
    let is_there = |column: &str| fields.iter().any(|f| f.name() == column);
    match source.columns.keys().find(|column| !is_there(column)) {
        Some(column) => {
            let columns: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
            plan_err!(
                "source '{name}' has no column '{column}' to give a type to; its columns are {}",
                columns.join(", ")
            )
        }
        None => Ok(()),
    }
}

/// Merged the way DataFusion merges the files of one table.
fn one_table(files: &[FileSchema]) -> Result<Folder> {
    if files.is_empty() {
        return Ok(Folder::OneTable(None));
    }
    let schemas = files.iter().map(|f| f.schema.as_ref().clone());
    Ok(Folder::OneTable(Some(Schema::try_merge(schemas)?)))
}

async fn read_file(
    ctx: &SessionContext,
    source: &FileSource,
    file: &FileSchema,
    compression: Compression,
) -> Result<DataFrame> {
    if source.format == SourceFormat::Arrow {
        let options = ArrowReadOptions {
            schema: Some(&file.schema),
            file_extension: "",
            ..Default::default()
        };
        return ctx.read_arrow(&file.url, options).await;
    }
    let options = CsvReadOptions::new()
        .has_header(true)
        .delimiter(source.delimiter)
        .file_compression_type(compression.to_file_compression())
        .file_extension("")
        .schema(&file.schema);
    ctx.read_csv(&file.url, options).await
}

/// What reads every file of the Parquet or JSON folder `url` as one table. Both readers match
/// columns by name and convert each file's values to the schema.
pub(crate) async fn folder_schema(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    compression: Compression,
) -> Result<Option<Found>> {
    let files = source_files(ctx, name, source, url, compression).await?;
    // DataFusion infers one Parquet file as well as this does, but not the order
    // of a JSON file's columns: see `json_source`.
    let is_own = files.len() == 1 && source.format != SourceFormat::Json;
    if files.is_empty() || is_own {
        return Ok(None);
    }
    let union = union_columns(name, &files)?;
    check_declared(name, source, &union)?;
    Ok(Some(Found {
        is_array: json_source::are_arrays(ctx, name, &files)?,
        schema: Arc::new(Schema::new(union)),
    }))
}

/// The rows of a folder's files, read already, as batches of one schema.
/// `by_name` is false for files without a header, which are matched by position.
pub(crate) fn combine(
    name: &str,
    files: Vec<(String, RecordBatch)>,
    by_name: bool,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let (files, batches): (Vec<FileSchema>, Vec<RecordBatch>) = files
        .into_iter()
        .map(|(path, batch)| {
            let file = FileSchema {
                url: path.clone(),
                path,
                schema: batch.schema(),
                size: 0,
                is_array: false,
            };
            (file, batch)
        })
        .unzip();
    if !by_name {
        check_same_count(name, &files)?;
    }
    let fields: Vec<Field> = union_columns(name, &files)?
        .into_iter()
        .map(|field| match field.data_type() {
            // No file has a value to take a type from, and Parquet needs one.
            DataType::Null => field.with_data_type(DataType::Utf8),
            _ => field,
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let batches = batches
        .iter()
        .map(|batch| {
            let columns = schema
                .fields()
                .iter()
                .map(|field| match batch.column_by_name(field.name()) {
                    Some(column) => arrow_cast(column, field.data_type()),
                    None => Ok(new_null_array(field.data_type(), batch.num_rows())),
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((schema, batches))
}

/// The files of a source folder: those with its format's extension (and its
/// compression's).
async fn source_files(
    ctx: &SessionContext,
    name: &str,
    source: &FileSource,
    url: &str,
    compression: Compression,
) -> Result<Vec<FileSchema>> {
    let (suffix, all) = (compression.extension(), source.all_files);
    match source.format {
        SourceFormat::Csv => {
            let format = CsvFormat::default()
                .with_has_header(source.has_header)
                .with_delimiter(source.delimiter)
                .with_file_compression_type(compression.to_file_compression());
            let kind = format!("csv {} {}", source.has_header, source.delimiter);
            let suffix = format!(".csv{suffix}");
            let mut files = format_schemas(ctx, url, all, &suffix, Some(&kind), &format).await?;
            for file in &mut files {
                file.schema = Arc::new(with_declared(source, &file.schema));
            }
            Ok(files)
        }
        SourceFormat::Json => {
            let suffix = format!(".json{suffix}");
            let read = |store, meta| async move {
                json_source::of_object(&store, &meta, compression).await
            };
            let mut files = file_schemas(ctx, url, all, &suffix, Some("json"), read).await?;
            let schemas = files.iter().map(|f| (f.path.as_str(), f.schema.as_ref()));
            json_source::check_values(ctx, name, source, schemas)?;
            for file in &mut files {
                file.schema = Arc::new(with_declared(source, &file.schema));
            }
            Ok(files)
        }
        SourceFormat::Arrow => {
            let state = &ctx.state();
            file_schemas(
                ctx,
                url,
                all,
                ".arrow",
                Some("arrow"),
                |store, meta| async move { arrow_source::of_object(state, &store, &meta).await },
            )
            .await
        }
        SourceFormat::Parquet => parquet_file_schemas(ctx, url, all).await,
        // `excel::register` reads the files itself and calls `combine`.
        SourceFormat::Excel => Ok(Vec::new()),
    }
}

fn check_same_count(name: &str, files: &[FileSchema]) -> Result<()> {
    let first = &files[0];
    let expected = first.schema.fields().len();
    match files.iter().find(|f| f.schema.fields().len() != expected) {
        Some(file) => plan_err!(
            "source '{name}' has no header, so its columns are matched by position, but {} \
             has {} columns and {} has {expected}",
            file.path,
            file.schema.fields().len(),
            first.path
        ),
        None => Ok(()),
    }
}

/// A column of a folder as its files are read in turn.
struct UnionColumn<'a> {
    name: &'a String,
    /// The type that holds every value so far.
    widened: DataType,
    /// Each type seen, with the first file that has it, for errors.
    seen: Vec<(&'a DataType, &'a str)>,
}

/// Every column of every file, the first file's in its own order, then each
/// new one as it first appears, with a type that holds every file's values.
fn union_columns(name: &str, files: &[FileSchema]) -> Result<Vec<Field>> {
    let mut columns: Vec<UnionColumn> = Vec::new();
    for file in files {
        for field in file.schema.fields() {
            let own = field.data_type();
            let Some(column) = columns.iter_mut().find(|c| c.name == field.name()) else {
                columns.push(UnionColumn {
                    name: field.name(),
                    widened: own.clone(),
                    seen: vec![(own, &file.path)],
                });
                continue;
            };
            match widen(&column.widened, own) {
                Some(data_type) => column.widened = data_type,
                None => {
                    let (data_type, first) = column
                        .seen
                        .iter()
                        .find(|(t, _)| widen(t, own).is_none())
                        .unwrap_or(&column.seen[0]);
                    return plan_err!(
                        "source '{name}' column '{}' is {data_type} in {first} but {own} in {}",
                        column.name,
                        file.path
                    );
                }
            }
            if column.seen.iter().all(|(t, _)| *t != own) {
                column.seen.push((own, &file.path));
            }
        }
    }
    // Nullable throughout: a file that lacks a column reads NULL.
    Ok(columns
        .into_iter()
        .map(|c| Field::new(c.name, c.widened, true))
        .collect())
}

/// The type that holds the values of both `a` and `b`, or `None` when only a
/// conversion that could change a value would. `Null` is a column with no values.
fn widen(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    match (a, b) {
        _ if a == b => Some(a.clone()),
        (Null, other) | (other, Null) => Some(other.clone()),
        _ if a.is_integer() && b.is_integer() => wider_integer(a, b),
        (float, other) | (other, float)
            if float.is_floating() && (other.is_integer() || other.is_floating()) =>
        {
            Some(Float64)
        }
        (Decimal128(p, s) | Decimal256(p, s), int) | (int, Decimal128(p, s) | Decimal256(p, s))
            if int.is_integer() =>
        {
            let is_wide = matches!((a, b), (Decimal256(..), _) | (_, Decimal256(..)));
            decimal_holding(*p, *s, integer_digits(int)?, is_wide)
        }
        // Text and binary variants, and structs with different fields.
        _ => {
            let field = |t: &DataType| Field::new("c", comparable(t), true);
            let mut merged = field(a);
            merged.try_merge(&field(b)).ok()?;
            Some(merged.data_type().clone())
        }
    }
}

fn wider_integer(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    // In order of width, so the first that holds both is the narrowest.
    [Int8, UInt8, Int16, UInt16, Int32, UInt32, Int64, UInt64]
        .into_iter()
        .find(|t| holds_integer(t, a) && holds_integer(t, b))
}

fn holds_integer(wide: &DataType, narrow: &DataType) -> bool {
    let (w, n) = (wide.primitive_width(), narrow.primitive_width());
    match (wide.is_signed_integer(), narrow.is_signed_integer()) {
        (true, false) => w > n,
        (false, true) => false,
        _ => w >= n,
    }
}

/// The most decimal digits a value of an integer type has.
fn integer_digits(t: &DataType) -> Option<i16> {
    use DataType::*;
    Some(match t {
        Int8 | UInt8 => 3,
        Int16 | UInt16 => 5,
        Int32 | UInt32 => 10,
        Int64 => 19,
        UInt64 => 20,
        _ => return None,
    })
}

/// The narrowest decimal with `scale` that holds a `precision` decimal and
/// every whole number of `digits` digits.
fn decimal_holding(precision: u8, scale: i8, digits: i16, is_wide: bool) -> Option<DataType> {
    // A negative scale can't hold a whole number's last digits.
    let whole = (i16::from(precision) - i16::from(scale)).max(digits);
    let new_scale = scale.max(0);
    let needed = u8::try_from(whole + i16::from(new_scale)).ok()?;
    if !is_wide && needed <= DECIMAL128_MAX_PRECISION {
        Some(DataType::Decimal128(needed, new_scale))
    } else if needed <= DECIMAL256_MAX_PRECISION {
        Some(DataType::Decimal256(needed, new_scale))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use DataType::*;

    #[test]
    fn whole_numbers_widen_in_either_order() {
        for (a, b, expected) in [
            (Int32, Int64, Some(Int64)),
            (UInt8, Int8, Some(Int16)),
            (UInt32, Int32, Some(Int64)),
            (UInt8, UInt64, Some(UInt64)),
            (UInt64, Int64, None),
            (Int64, Float64, Some(Float64)),
            (Int32, Float32, Some(Float64)),
            (Int64, Decimal128(10, 2), Some(Decimal128(21, 2))),
            (Int8, Decimal128(10, 2), Some(Decimal128(10, 2))),
            (Int64, Decimal128(38, 30), Some(Decimal256(49, 30))),
            (Int64, Decimal256(76, 70), None),
            (Int32, Decimal128(5, -2), Some(Decimal128(10, 0))),
            (Null, Date32, Some(Date32)),
        ] {
            assert_eq!(widen(&a, &b), expected, "{a} {b}");
            assert_eq!(widen(&b, &a), expected, "{b} {a}");
        }
    }

    #[test]
    fn other_differences_have_no_common_type() {
        for (a, b) in [
            (Int64, Utf8),
            (Date32, Utf8),
            (Boolean, Int64),
            (Float64, Decimal128(10, 2)),
            (Decimal128(10, 2), Decimal128(12, 2)),
        ] {
            assert_eq!(widen(&a, &b), None, "{a} {b}");
        }
    }
}
