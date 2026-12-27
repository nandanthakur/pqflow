//! Reads the values of documents into the columns of a table, as the types that
//! `column_types` has. A value that doesn't fit its column is an error, never a NULL, and the
//! error says what kind of value it is without showing it.

use datafusion::arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int64Builder, ListBuilder, StringBuilder, TimestampMicrosecondBuilder,
};
use datafusion::arrow::datatypes::DataType;
use std::error::Error;
use std::sync::Arc;

pub(crate) type AnyError = Box<dyn Error + Send + Sync>;

pub(crate) const DAY_MICROS: i64 = 86_400_000_000;

/// A value of a document, as each type of column takes it: `None` if it doesn't fit.
pub(crate) trait Value: Copy {
    /// What an error calls the thing that has the value, such as "a document".
    const OWNER: &'static str;

    fn is_null(self) -> bool;
    /// What an error calls the value, which it doesn't show.
    fn kind(self) -> &'static str;
    /// What a text column has for it, which can be any value; `None` for a NULL.
    fn text(self) -> Result<Option<String>, AnyError>;
    fn integer(self) -> Option<i64>;
    fn double(self) -> Option<f64>;
    /// More decimals than `scale` are rounded.
    fn decimal(self, precision: u8, scale: i8) -> Option<i128>;
    fn boolean(self) -> Option<bool>;
    /// Microseconds since 1970. One that is at midnight fits a date.
    fn micros(self) -> Option<i64>;
    fn binary(self) -> Option<Vec<u8>>;
    /// The texts of a list.
    fn texts(self) -> Result<Option<Vec<Option<String>>>, AnyError>;
}

/// A column being read.
pub(crate) enum Builder {
    Text(StringBuilder),
    Integer(Int64Builder),
    Double(Float64Builder),
    Decimal(Decimal128Builder, u8, i8),
    Boolean(BooleanBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Date(Date32Builder),
    Binary(BinaryBuilder),
    List(ListBuilder<StringBuilder>),
}

impl Builder {
    pub(crate) fn new(data_type: &DataType) -> Result<Self, AnyError> {
        Ok(match data_type {
            DataType::Utf8 => Self::Text(StringBuilder::new()),
            DataType::Int64 => Self::Integer(Int64Builder::new()),
            DataType::Float64 => Self::Double(Float64Builder::new()),
            DataType::Decimal128(precision, scale) => Self::Decimal(
                Decimal128Builder::new().with_data_type(data_type.clone()),
                *precision,
                *scale,
            ),
            DataType::Boolean => Self::Boolean(BooleanBuilder::new()),
            DataType::Timestamp(_, zone) => {
                Self::Timestamp(TimestampMicrosecondBuilder::new().with_timezone_opt(zone.clone()))
            }
            DataType::Date32 => Self::Date(Date32Builder::new()),
            DataType::Binary => Self::Binary(BinaryBuilder::new()),
            DataType::List(_) => Self::List(ListBuilder::new(StringBuilder::new())),
            other => return Err(format!("no column can be {other}").into()),
        })
    }

    /// Adds a value, `None` when the document has none. The error continues a sentence that
    /// begins with the field.
    pub(crate) fn append<V: Value>(&mut self, value: Option<V>) -> Result<(), AnyError> {
        let value = value.filter(|value| !value.is_null());
        match self {
            Self::Text(column) => {
                column.append_option(value.map(V::text).transpose()?.flatten());
            }
            Self::Integer(column) => {
                column.append_option(fitting(value, V::integer, || "bigint".into())?);
            }
            Self::Double(column) => {
                column.append_option(fitting(value, V::double, || "double".into())?);
            }
            Self::Decimal(column, precision, scale) => {
                let (precision, scale) = (*precision, *scale);
                let name = || format!("decimal({precision}, {scale})");
                column.append_option(fitting(value, |v| v.decimal(precision, scale), name)?);
            }
            Self::Boolean(column) => {
                column.append_option(fitting(value, V::boolean, || "boolean".into())?);
            }
            Self::Timestamp(column) => {
                column.append_option(fitting(value, V::micros, || "timestamp".into())?);
            }
            Self::Date(column) => {
                column.append_option(fitting(value, day, || "date".into())?);
            }
            Self::Binary(column) => {
                column.append_option(fitting(value, V::binary, || "binary".into())?);
            }
            Self::List(column) => {
                if let Some(value) = value {
                    let items = value.texts()?;
                    for item in items.ok_or_else(|| misfit(value, "text[]"))? {
                        column.values().append_option(item);
                    }
                }
                column.append(value.is_some());
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Text(mut column) => Arc::new(column.finish()),
            Self::Integer(mut column) => Arc::new(column.finish()),
            Self::Double(mut column) => Arc::new(column.finish()),
            Self::Decimal(mut column, ..) => Arc::new(column.finish()),
            Self::Boolean(mut column) => Arc::new(column.finish()),
            Self::Timestamp(mut column) => Arc::new(column.finish()),
            Self::Date(mut column) => Arc::new(column.finish()),
            Self::Binary(mut column) => Arc::new(column.finish()),
            Self::List(mut column) => Arc::new(column.finish()),
        }
    }
}

fn day<V: Value>(value: V) -> Option<i32> {
    let midnight = value.micros().filter(|at| at.rem_euclid(DAY_MICROS) == 0)?;
    i32::try_from(midnight / DAY_MICROS).ok()
}

fn fitting<V: Value, T>(
    value: Option<V>,
    read: impl Fn(V) -> Option<T>,
    column: impl Fn() -> String,
) -> Result<Option<T>, AnyError> {
    let Some(value) = value else {
        return Ok(None);
    };
    match read(value) {
        Some(read) => Ok(Some(read)),
        None => Err(misfit(value, &column())),
    }
}

fn misfit<V: Value>(value: V, column: &str) -> AnyError {
    let (kind, owner) = (value.kind(), V::OWNER);
    format!(
        "holds {kind} in {owner}, which doesn't fit its column's type, {column}; give the field \
         another type in the source's `columns` (text holds any value)"
    )
    .into()
}
