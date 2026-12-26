//! Column types as pqflow compares them and as it writes them.

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::error::Result;
use datafusion::prelude::{cast, DataFrame, Expr};
use std::sync::Arc;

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
    df.select(columns)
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
