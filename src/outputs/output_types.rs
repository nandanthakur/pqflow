//! The column types of model outputs: what pqflow writes, so other tools can
//! read the files, and how it reads outputs whose files disagree because an
//! older version wrote some of them.
//!
//! `read_output` and `register_output` are the only way to read an output. When
//! DataFusion refuses a directory because old files hold view text and new ones plain
//! text, they try again with a schema merged file by file.

use crate::connectors::source_columns::parquet_file_schemas;
use crate::util::column_types::{comparable, portable_type};
use anyhow::Result;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::prelude::*;

/// Read a model's output, or one partition of it.
pub(crate) async fn read_output(
    ctx: &SessionContext,
    url: &str,
    options: ParquetReadOptions<'_>,
) -> datafusion::error::Result<DataFrame> {
    let error = match ctx.read_parquet(url, options.clone()).await {
        Ok(df) => return Ok(df),
        Err(e) => e,
    };
    match mixed_text_schema(ctx, url).await {
        Some(schema) => ctx.read_parquet(url, options.schema(&schema)).await,
        None => Err(error),
    }
}

/// `read_output`, registered as the table `name`.
pub(crate) async fn register_output(
    ctx: &SessionContext,
    name: &str,
    url: &str,
    options: ParquetReadOptions<'_>,
) -> datafusion::error::Result<()> {
    let Err(error) = ctx.register_parquet(name, url, options.clone()).await else {
        return Ok(());
    };
    match mixed_text_schema(ctx, url).await {
        Some(schema) => {
            ctx.register_parquet(name, url, options.schema(&schema))
                .await
        }
        None => Err(error),
    }
}

/// One schema for a directory whose files hold the same text or binary column
/// both as a view type (written before M44) and as a plain one. DataFusion
/// merges the files' schemas before it folds those types together, so it
/// refuses such a directory. `None` when that isn't why the read failed: the
/// caller then reports DataFusion's own error.
pub(crate) async fn mixed_text_schema(ctx: &SessionContext, url: &str) -> Option<Schema> {
    let table_url = ListingTableUrl::parse(url).ok()?;
    if !table_url.is_collection() {
        return None;
    }
    let files = parquet_file_schemas(ctx, url).await.ok()?;
    let mut schemas = Vec::with_capacity(files.len());
    for file in &files {
        let fields: Vec<Field> = file
            .schema
            .fields()
            .iter()
            .map(|f| Field::new(f.name(), comparable(f.data_type()), f.is_nullable()))
            .collect();
        schemas.push(Schema::new(fields));
    }
    let merged = Schema::try_merge(schemas.clone()).ok()?;
    // A column some files lack reads as NULL there.
    let fields: Vec<Field> = merged
        .fields()
        .iter()
        .map(|f| {
            let everywhere = schemas.iter().all(|s| s.index_of(f.name()).is_ok());
            Field::new(
                f.name(),
                as_read(f.data_type()),
                f.is_nullable() || !everywhere,
            )
        })
        .collect();
    Some(Schema::new(fields))
}

/// The type DataFusion reads a top-level text or binary column as.
fn as_read(t: &DataType) -> DataType {
    match t {
        DataType::Utf8 => DataType::Utf8View,
        DataType::Binary => DataType::BinaryView,
        other => other.clone(),
    }
}

/// `df` with its columns cast to `portable_type`, or as it is when none changes.
pub(crate) fn portable_types(df: DataFrame) -> Result<DataFrame> {
    let mut changed = false;
    let columns: Vec<Expr> = df
        .schema()
        .iter()
        .map(|(qualifier, field)| {
            let column = Expr::Column((qualifier, field).into());
            let portable = portable_type(field.data_type());
            if portable == *field.data_type() {
                return column;
            }
            changed = true;
            cast(column, portable).alias(field.name())
        })
        .collect();
    if !changed {
        return Ok(df);
    }
    Ok(df.select(columns)?)
}
