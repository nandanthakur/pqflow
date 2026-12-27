//! MongoDB's values: the column type each kind of value asks for, the columns they are read
//! into, and the comparisons the server makes as DataFusion does.
//!
//! A value that doesn't fit its column is an error, never a NULL. A text column holds any
//! value: a string as it is, everything else as `text` writes it.

use crate::connectors::column_types::column_type;
use crate::connectors::databases::shared::scan::LibraryError;
use datafusion::arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int64Builder, ListBuilder, StringBuilder, TimestampMicrosecondBuilder,
};
use datafusion::arrow::compute::kernels::cast_utils::parse_decimal;
use datafusion::arrow::datatypes::{DataType, Decimal128Type};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{Bson, DateTime, RawBinaryRef, RawBsonRef, Uuid};
use std::sync::Arc;

const DAY_MILLIS: i64 = 86_400_000;

fn declared(name: &str) -> DataType {
    column_type(name).expect("a type this file names")
}

/// The type of a column with this value in it; `None` for a NULL.
pub(super) fn type_of(value: RawBsonRef<'_>) -> Option<DataType> {
    Some(declared(match value {
        RawBsonRef::Null | RawBsonRef::Undefined => return None,
        RawBsonRef::Int32(_) | RawBsonRef::Int64(_) => "bigint",
        RawBsonRef::Double(_) => "double",
        RawBsonRef::Decimal128(_) => "decimal",
        RawBsonRef::Boolean(_) => "boolean",
        // Never a date, whatever the time: the type would depend on the sampled documents.
        RawBsonRef::DateTime(_) => "timestamp",
        RawBsonRef::Array(_) => "text[]",
        RawBsonRef::Binary(binary) if uuid(binary).is_none() => "binary",
        _ => "text",
    }))
}

/// The type of a column that has values of both.
pub(super) fn common(a: DataType, b: DataType) -> DataType {
    match (a, b) {
        (a, b) if a == b => a,
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            DataType::Float64
        }
        (decimal @ DataType::Decimal128(..), DataType::Int64 | DataType::Float64)
        | (DataType::Int64 | DataType::Float64, decimal @ DataType::Decimal128(..)) => decimal,
        _ => DataType::Utf8,
    }
}

fn uuid(binary: RawBinaryRef<'_>) -> Option<Uuid> {
    match binary.subtype {
        BinarySubtype::Uuid => Some(Uuid::from_bytes(binary.bytes.try_into().ok()?)),
        _ => None,
    }
}

/// A value in a text column; `None` for a NULL. What isn't a plain value is JSON, in the
/// relaxed form MongoDB's tools write.
fn text(value: RawBsonRef<'_>) -> Result<Option<String>, LibraryError> {
    let plain = match value {
        RawBsonRef::Null | RawBsonRef::Undefined => return Ok(None),
        RawBsonRef::String(text) => Some(text.to_string()),
        RawBsonRef::ObjectId(id) => Some(id.to_hex()),
        RawBsonRef::Decimal128(number) => Some(number.to_string()),
        RawBsonRef::Binary(binary) => uuid(binary).map(|uuid| uuid.to_string()),
        // `None` after the year 9999.
        RawBsonRef::DateTime(at) => at.try_to_rfc3339_string().ok(),
        _ => None,
    };
    match plain {
        Some(text) => Ok(Some(text)),
        None => {
            let mut json = String::new();
            write_json(value, &mut json)?;
            Ok(Some(json))
        }
    }
}

/// Documents keep the order of their fields, which `serde_json` would sort.
fn write_json(value: RawBsonRef<'_>, json: &mut String) -> Result<(), LibraryError> {
    match value {
        RawBsonRef::Document(document) => {
            json.push('{');
            for (i, field) in document.iter().enumerate() {
                let (name, value) = field?;
                if i > 0 {
                    json.push(',');
                }
                json.push_str(&serde_json::to_string(name.as_str())?);
                json.push(':');
                write_json(value, json)?;
            }
            json.push('}');
        }
        RawBsonRef::Array(array) => {
            json.push('[');
            for (i, value) in array.into_iter().enumerate() {
                if i > 0 {
                    json.push(',');
                }
                write_json(value?, json)?;
            }
            json.push(']');
        }
        scalar => {
            let mut scalar = Bson::try_from(scalar)?.into_relaxed_extjson();
            // The feature `substrait` turns on serde_json's `preserve_order`, and which features a
            // build has must not change what it reads.
            scalar.sort_all_objects();
            json.push_str(&scalar.to_string());
        }
    }
    Ok(())
}

/// A column being read.
pub(super) enum Builder {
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
    pub(super) fn new(data_type: &DataType) -> Result<Self, LibraryError> {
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

    /// Adds a document's value, `None` when it has none. The error continues a sentence that
    /// begins with the field.
    pub(super) fn append(&mut self, value: Option<RawBsonRef<'_>>) -> Result<(), LibraryError> {
        let value =
            value.filter(|value| !matches!(value, RawBsonRef::Null | RawBsonRef::Undefined));
        let misfit = |column: &str| -> LibraryError {
            let kind = value.map_or("nothing", kind);
            format!(
                "holds {kind} in a document, which doesn't fit its column's type, {column}; give \
                 the field another type in the source's `columns` (text holds any value)"
            )
            .into()
        };
        match self {
            Self::Text(column) => column.append_option(value.map(text).transpose()?.flatten()),
            Self::Integer(column) => column.append_option(
                value
                    .map(|value| integer(value).ok_or_else(|| misfit("bigint")))
                    .transpose()?,
            ),
            Self::Double(column) => column.append_option(
                value
                    .map(|value| double(value).ok_or_else(|| misfit("double")))
                    .transpose()?,
            ),
            Self::Decimal(column, precision, scale) => column.append_option(
                value
                    .map(|value| {
                        decimal(value, *precision, *scale)
                            .ok_or_else(|| misfit(&format!("decimal({precision}, {scale})")))
                    })
                    .transpose()?,
            ),
            Self::Boolean(column) => column.append_option(
                value
                    .map(|value| value.as_bool().ok_or_else(|| misfit("boolean")))
                    .transpose()?,
            ),
            Self::Timestamp(column) => column.append_option(
                value
                    .map(|value| {
                        let at = value.as_datetime().map(DateTime::timestamp_millis);
                        let micros = at.and_then(|at| at.checked_mul(1000));
                        micros.ok_or_else(|| misfit("timestamp"))
                    })
                    .transpose()?,
            ),
            Self::Date(column) => column.append_option(
                value
                    .map(|value| {
                        let at = value.as_datetime().map(DateTime::timestamp_millis);
                        let midnight = at.filter(|at| at.rem_euclid(DAY_MILLIS) == 0);
                        let day = midnight.and_then(|at| i32::try_from(at / DAY_MILLIS).ok());
                        day.ok_or_else(|| misfit("date"))
                    })
                    .transpose()?,
            ),
            Self::Binary(column) => column.append_option(
                value
                    .map(|value| {
                        let binary = value.as_binary().map(|binary| binary.bytes);
                        binary.ok_or_else(|| misfit("binary"))
                    })
                    .transpose()?,
            ),
            Self::List(column) => {
                if let Some(value) = value {
                    let items = value.as_array().ok_or_else(|| misfit("text[]"))?;
                    for item in items {
                        column.values().append_option(text(item?)?);
                    }
                }
                column.append(value.is_some());
            }
        }
        Ok(())
    }

    pub(super) fn finish(self) -> ArrayRef {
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

/// What an error calls a value, which it doesn't show.
fn kind(value: RawBsonRef<'_>) -> &'static str {
    match value {
        RawBsonRef::Int32(_) | RawBsonRef::Int64(_) => "a whole number",
        RawBsonRef::Double(v) if v.is_finite() && v.fract() == 0.0 => "a large number",
        RawBsonRef::Double(v) if v.is_finite() => "a number with decimals",
        RawBsonRef::Double(_) => "NaN or an infinity",
        RawBsonRef::Decimal128(_) => "a decimal",
        RawBsonRef::String(_) => "a string",
        RawBsonRef::Boolean(_) => "a boolean",
        RawBsonRef::DateTime(_) => "a date",
        RawBsonRef::Document(_) => "a document",
        RawBsonRef::Array(_) => "an array",
        RawBsonRef::Binary(_) => "binary data",
        RawBsonRef::ObjectId(_) => "an ObjectId",
        _ => "another kind of value",
    }
}

/// Whole numbers whose neighbours a double can't tell apart start here.
const EXACT: f64 = 9_007_199_254_740_992.0;

/// Shells store whole numbers as doubles, so one without decimals is a whole number.
fn integer(value: RawBsonRef<'_>) -> Option<i64> {
    match value {
        RawBsonRef::Int32(v) => Some(v.into()),
        RawBsonRef::Int64(v) => Some(v),
        RawBsonRef::Double(v) if v.fract() == 0.0 && v.abs() <= EXACT => Some(v as i64),
        _ => None,
    }
}

fn double(value: RawBsonRef<'_>) -> Option<f64> {
    match value {
        RawBsonRef::Double(v) => Some(v),
        RawBsonRef::Int32(v) => Some(v.into()),
        RawBsonRef::Int64(v) => {
            let near = v as f64;
            (near as i128 == v.into()).then_some(near)
        }
        _ => None,
    }
}

/// More decimals than the column has are rounded.
fn decimal(value: RawBsonRef<'_>, precision: u8, scale: i8) -> Option<i128> {
    let digits = match value {
        RawBsonRef::Decimal128(v) => v.to_string(),
        RawBsonRef::Int32(v) => v.to_string(),
        RawBsonRef::Int64(v) => v.to_string(),
        RawBsonRef::Double(v) => v.to_string(),
        _ => return None,
    };
    parse_decimal::<Decimal128Type>(&digits, precision, scale).ok()
}

/// The server's operator for `column op value`, and the values of which one must match;
/// `None` when it might leave out a row that DataFusion would keep. The server compares
/// values of one kind only, so one that doesn't fit the column is left out, not an error.
pub(super) fn comparison(
    column: &DataType,
    op: Operator,
    value: &ScalarValue,
) -> Option<(&'static str, Vec<Bson>)> {
    if value.is_null() {
        return None;
    }
    let name = match op {
        Operator::Eq => "$eq",
        Operator::NotEq => "$ne",
        Operator::Lt => "$lt",
        Operator::LtEq => "$lte",
        Operator::Gt => "$gt",
        Operator::GtEq => "$gte",
        _ => return None,
    };
    let one = |value: Bson| Some((name, vec![value]));
    match (column, value) {
        (DataType::Utf8, value) => {
            let strings = (op == Operator::Eq).then(|| strings(value.try_as_str()??))??;
            Some((name, strings))
        }
        (DataType::Int64, ScalarValue::Int64(Some(v))) => one(Bson::Int64(*v)),
        (DataType::Boolean, ScalarValue::Boolean(Some(v))) => one(Bson::Boolean(*v)),
        (DataType::Date32, ScalarValue::Date32(Some(day))) => {
            let at = i64::from(*day) * DAY_MILLIS;
            one(Bson::DateTime(DateTime::from_millis(at)))
        }
        (DataType::Timestamp(..), ScalarValue::TimestampMicrosecond(Some(at), _)) => {
            // Between two milliseconds, `<` and `<=` are both `<=` of the first.
            let (millis, exact) = (at.div_euclid(1000), at.rem_euclid(1000) == 0);
            let name = match op {
                _ if exact => name,
                Operator::Lt | Operator::LtEq => "$lte",
                Operator::Gt | Operator::GtEq => "$gt",
                _ => return None,
            };
            Some((name, vec![Bson::DateTime(DateTime::from_millis(millis))]))
        }
        _ => None,
    }
}

/// Every value `text` writes as `wanted`; `None` when that isn't certain, as for the digits
/// of a number.
fn strings(wanted: &str) -> Option<Vec<Bson>> {
    let string = Bson::String(wanted.to_string());
    if let Ok(id) = ObjectId::parse_str(wanted) {
        // Without a letter it may also be a number.
        let certain = id.to_hex() == wanted && wanted.contains(|c: char| c.is_ascii_alphabetic());
        return certain.then(|| vec![string, Bson::ObjectId(id)]);
    }
    if let Ok(uuid) = Uuid::parse_str(wanted) {
        let certain = uuid.to_string() == wanted;
        return certain.then(|| vec![string, Bson::Binary(uuid.into())]);
    }
    let other = wanted.starts_with(|c: char| c.is_ascii_digit() || "-+{[".contains(c))
        || ["true", "false", "NaN", "Infinity"].contains(&wanted);
    (!other).then(|| vec![string])
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use mongodb::bson::{doc, rawdoc, Decimal128};

    /// `value` read into a column of the type, as printed.
    fn read(column: &str, value: impl Into<Bson>) -> Result<String, String> {
        let document = doc! { "v": value.into() };
        let raw = mongodb::bson::RawDocumentBuf::try_from(&document).unwrap();
        let mut builder = Builder::new(&declared(column)).unwrap();
        let value = raw.get("v").unwrap();
        builder.append(value).map_err(|e| e.to_string())?;
        Ok(array_value_to_string(&builder.finish(), 0).unwrap())
    }

    #[test]
    fn the_parts_of_a_value_have_one_order_in_every_build() {
        let regex = mongodb::bson::Regex {
            pattern: "^a".try_into().unwrap(),
            options: "i".try_into().unwrap(),
        };
        let expected = r#"{"$regularExpression":{"options":"i","pattern":"^a"}}"#;
        assert_eq!(
            read("text", Bson::RegularExpression(regex)).unwrap(),
            expected
        );
    }

    #[test]
    fn a_number_is_read_whole_or_not_at_all() {
        let number = |text: &str| Bson::Decimal128(text.parse::<Decimal128>().unwrap());
        for (column, value, expected) in [
            (
                "bigint",
                Bson::Int64(i64::MIN),
                Some("-9223372036854775808"),
            ),
            ("bigint", Bson::Double(-3.0), Some("-3")),
            ("bigint", Bson::Double(0.5), None),
            ("bigint", Bson::Double(1e300), None),
            ("bigint", Bson::Double(f64::NAN), None),
            ("bigint", number("3"), None),
            ("double", Bson::Int64(1 << 60), Some("1.152921504606847e18")),
            ("double", Bson::Int64((1 << 60) + 1), None),
            ("double", Bson::Int64(i64::MAX), None),
            ("decimal", number("1E+3"), Some("1000.00000000000000000000")),
            ("decimal", number("-0.5"), Some("-0.50000000000000000000")),
            ("decimal", number("1E-21"), Some("0.00000000000000000000")),
            ("decimal", number("1E+18"), None),
            ("decimal", number("NaN"), None),
            ("decimal", number("Infinity"), None),
            ("decimal", Bson::Double(0.1), Some("0.10000000000000000000")),
            ("decimal(5, 2)", number("999.99"), Some("999.99")),
            ("decimal(5, 2)", number("999.996"), None),
            ("decimal(5, 2)", Bson::Double(1.0), Some("1.00")),
        ] {
            let got = read(column, value.clone()).ok();
            assert_eq!(got.as_deref(), expected, "{value} as {column}");
        }
    }

    #[test]
    fn the_type_two_values_share_holds_both() {
        for (a, b, expected) in [
            ("bigint", "double", "double"),
            ("decimal", "bigint", "decimal"),
            ("double", "decimal", "decimal"),
            ("timestamp", "bigint", "text"),
            ("text[]", "text", "text"),
        ] {
            assert_eq!(common(declared(a), declared(b)), declared(expected));
            assert_eq!(common(declared(b), declared(a)), declared(expected));
        }
    }

    /// Whatever is pushed down for a text must match every value that is read as that text.
    #[test]
    fn a_text_filter_finds_every_value_read_as_the_text() {
        let id = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
        let digits = ObjectId::parse_str("650102030405060708091011").unwrap();
        for value in [
            Bson::String("DE".into()),
            Bson::String(String::new()),
            Bson::ObjectId(id),
            Bson::ObjectId(digits),
            Bson::Binary(Uuid::from_bytes([7; 16]).into()),
            Bson::Int32(5),
            Bson::Double(-1.5),
            Bson::Double(f64::NAN),
            Bson::Boolean(true),
            Bson::Decimal128("NaN".parse().unwrap()),
            Bson::Decimal128("Infinity".parse().unwrap()),
            Bson::Decimal128("650102030405060708091011".parse().unwrap()),
            Bson::DateTime(DateTime::from_millis(0)),
            Bson::DateTime(DateTime::MAX),
            Bson::Symbol("DE".into()),
            Bson::MaxKey,
            Bson::Array(vec![1.into()]),
            Bson::Document(doc! { "a": 1 }),
        ] {
            let text = read("text", value.clone()).unwrap();
            if let Some(found) = strings(&text) {
                assert!(found.contains(&value), "{value} is read as {text}");
            }
        }
        assert_eq!(strings("DE").unwrap().len(), 1);
        assert_eq!(strings(&id.to_hex()).unwrap().len(), 2);
    }

    #[test]
    fn a_time_between_two_milliseconds_is_compared_with_the_right_one() {
        let column = declared("timestamp");
        let pushed = |op, at| {
            let value = ScalarValue::TimestampMicrosecond(Some(at), Some("UTC".into()));
            let (op, values) = comparison(&column, op, &value)?;
            Some((op, values[0].as_datetime().unwrap().timestamp_millis()))
        };
        assert_eq!(pushed(Operator::Gt, 2000), Some(("$gt", 2)));
        assert_eq!(pushed(Operator::GtEq, 2001), Some(("$gt", 2)));
        assert_eq!(pushed(Operator::Lt, 2001), Some(("$lte", 2)));
        assert_eq!(pushed(Operator::Lt, -1), Some(("$lte", -1)));
        assert_eq!(pushed(Operator::Eq, 2001), None);
    }

    #[test]
    fn missing_null_and_undefined_are_null() {
        let raw = rawdoc! { "a": null, "b": [null, "x", 1] };
        for column in ["text", "bigint", "text[]", "date"] {
            let mut builder = Builder::new(&declared(column)).unwrap();
            builder.append(None).unwrap();
            builder.append(raw.get("a").unwrap()).unwrap();
            builder.append(Some(RawBsonRef::Undefined)).unwrap();
            assert_eq!(builder.finish().null_count(), 3, "{column}");
        }
        assert_eq!(read("text[]", vec!["x", "y"]).unwrap(), "[x, y]");
    }
}
