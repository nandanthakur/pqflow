//! The column types of model outputs: what pqflow writes, so other tools can
//! read the files, and how it reads outputs whose files disagree because an
//! older version wrote some of them.

use crate::location::list_meta;
use anyhow::Result;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, TimeUnit};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::prelude::*;
use std::sync::Arc;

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
async fn mixed_text_schema(ctx: &SessionContext, url: &str) -> Option<Schema> {
    let table_url = ListingTableUrl::parse(url).ok()?;
    if !table_url.is_collection() {
        return None;
    }
    let store = ctx.runtime_env().object_store(&table_url).ok()?;
    let state = ctx.state();
    let format =
        ParquetFormat::default().with_options(state.default_table_options().parquet.clone());
    let mut files = list_meta(&store, table_url.prefix()).await.ok()?;
    files.retain(|f| f.location.as_ref().ends_with(".parquet"));
    files.sort_by(|a, b| a.location.cmp(&b.location));

    let mut schemas = Vec::with_capacity(files.len());
    for file in &files {
        let schema = format
            .infer_schema(&state, &store, std::slice::from_ref(file))
            .await
            .ok()?;
        let fields: Vec<Field> = schema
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

/// Parquet reads text and binary back as the view types, so a model that
/// produces `Utf8` must not look changed.
pub(crate) fn comparable(t: &DataType) -> DataType {
    map_leaves(t, &|leaf| match leaf {
        DataType::LargeUtf8 | DataType::Utf8View => Some(DataType::Utf8),
        DataType::LargeBinary | DataType::BinaryView => Some(DataType::Binary),
        _ => None,
    })
}

/// The type a column is written as: other tools (pyarrow, for one) cannot read
/// the view types, and Parquet's TIMESTAMP has no second unit, so a seconds
/// timestamp would be a bare INT64.
pub(crate) fn portable_type(t: &DataType) -> DataType {
    map_leaves(t, &|leaf| match leaf {
        DataType::Utf8View => Some(DataType::Utf8),
        DataType::BinaryView => Some(DataType::Binary),
        DataType::Timestamp(TimeUnit::Second, tz) => {
            Some(DataType::Timestamp(TimeUnit::Millisecond, tz.clone()))
        }
        _ => None,
    })
}

/// `t` with each leaf type `leaf` returns a replacement for swapped, inside
/// lists, structs and maps too.
fn map_leaves(t: &DataType, leaf: &dyn Fn(&DataType) -> Option<DataType>) -> DataType {
    let field = |f: &FieldRef| -> FieldRef {
        Arc::new(
            Field::new(f.name(), map_leaves(f.data_type(), leaf), f.is_nullable())
                .with_metadata(f.metadata().clone()),
        )
    };
    match t {
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(field(f), *n),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        other => leaf(other).unwrap_or_else(|| other.clone()),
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
