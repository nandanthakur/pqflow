//! Column types as pqflow compares them, as it writes them, and as a project names them.

use crate::util::sql::{is_identifier, quote_ident};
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

/// How a model's SQL gets `column` into a place that has no type like `t`.
pub(crate) fn as_text_advice(column: &str, t: &DataType) -> String {
    if !t.is_nested() {
        return "cast it in the model's SQL".to_string();
    }
    let is_plain = is_identifier(column) && column == column.to_lowercase();
    let column = match is_plain {
        true => column.to_string(),
        false => quote_ident(column),
    };
    format!("write to_json({column}) in the model's SQL")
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

/// The names that a project can give a type, as messages list them.
const TYPE_NAMES: &str = "text, boolean, tinyint, smallint, int, bigint, real, double, decimal, \
     decimal(p, s), date, time, timestamp, timestamptz, interval, binary, struct, map, or one of \
     them with [] for a list";

/// The name of the type that a project writes as `text`, in the form of `type_name`.
/// `decimal` and `timestamp` stand for every one of their kind (`is_type`).
pub(crate) fn expected_type(text: &str) -> Result<String, String> {
    let words = text.to_ascii_lowercase();
    let words = words.split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some(item) = words.strip_suffix("[]") {
        return Ok(format!("{}[]", expected_type(item)?));
    }
    let digits = |name: &str| {
        let digits = name
            .strip_prefix("decimal")
            .or_else(|| name.strip_prefix("numeric"))?
            .trim_start()
            .strip_prefix('(')?
            .strip_suffix(')')?;
        let (precision, scale) = digits.split_once(',').unwrap_or((digits, "0"));
        let precision: u8 = precision.trim().parse().ok()?;
        let scale: i8 = scale.trim().parse().ok()?;
        Some(format!("decimal({precision}, {scale})"))
    };
    let unsigned = words.strip_suffix(" unsigned");
    let name = match unsigned.unwrap_or(&words) {
        "tinyint" => "tinyint",
        "smallint" => "smallint",
        "int" | "integer" => "int",
        "bigint" => "bigint",
        _ if unsigned.is_some() => "",
        "text" | "varchar" | "string" => "text",
        "boolean" | "bool" => "boolean",
        "real" | "float" => "real",
        "double" | "double precision" => "double",
        "decimal" | "numeric" => "decimal",
        "date" => "date",
        "time" => "time",
        "timestamp" => "timestamp",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "interval" => "interval",
        "binary" | "bytea" => "binary",
        "struct" => "struct",
        "map" => "map",
        other => return digits(other).ok_or_else(|| unknown_type(text)),
    };
    match unsigned {
        _ if name.is_empty() => Err(unknown_type(text)),
        Some(_) => Ok(format!("{name} unsigned")),
        None => Ok(name.to_string()),
    }
}

fn unknown_type(text: &str) -> String {
    format!("\"{text}\" is not a type; use {TYPE_NAMES}")
}

/// What SQL calls `t`. The types that Parquet and DataFusion have several of, such as those for
/// text, have one name.
pub(crate) fn type_name(t: &DataType) -> String {
    let name = match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "text",
        DataType::Boolean => "boolean",
        DataType::Int8 => "tinyint",
        DataType::Int16 => "smallint",
        DataType::Int32 => "int",
        DataType::Int64 => "bigint",
        DataType::UInt8 => "tinyint unsigned",
        DataType::UInt16 => "smallint unsigned",
        DataType::UInt32 => "int unsigned",
        DataType::UInt64 => "bigint unsigned",
        DataType::Float16 | DataType::Float32 => "real",
        DataType::Float64 => "double",
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => return format!("decimal({p}, {s})"),
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Time32(_) | DataType::Time64(_) => "time",
        DataType::Timestamp(_, None) => "timestamp",
        DataType::Timestamp(_, Some(_)) => "timestamptz",
        DataType::Interval(_) | DataType::Duration(_) => "interval",
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary",
        DataType::Struct(_) => "struct",
        DataType::Map(..) => "map",
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _) => return format!("{}[]", type_name(f.data_type())),
        DataType::Dictionary(_, values) => return type_name(values),
        other => return other.to_string(),
    };
    name.to_string()
}

/// Whether a column of the type `actual`, a `type_name`, is what `expected` asks for. Two types
/// are asked for loosely: `decimal` without digits, and `timestamp`, which is also what the
/// `columns` of a source call a time with a zone.
pub(crate) fn is_type(expected: &str, actual: &str) -> bool {
    if let (Some(expected), Some(actual)) = (expected.strip_suffix("[]"), actual.strip_suffix("[]"))
    {
        return is_type(expected, actual);
    }
    match expected {
        "decimal" => actual.starts_with("decimal(") && actual.ends_with(')'),
        "timestamp" => matches!(actual, "timestamp" | "timestamptz"),
        _ => expected == actual,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_type_has_one_name_whatever_a_project_calls_it() {
        for (text, name) in [
            ("VARCHAR", "text"),
            ("Integer", "int"),
            ("double  precision", "double"),
            ("decimal(10,2)", "decimal(10, 2)"),
            ("NUMERIC (5)", "decimal(5, 0)"),
            ("bigint unsigned", "bigint unsigned"),
            ("timestamp with time zone", "timestamptz"),
            ("text[]", "text[]"),
            ("decimal(4, 1)[][]", "decimal(4, 1)[][]"),
        ] {
            assert_eq!(expected_type(text).as_deref(), Ok(name), "{text}");
        }
        for text in [
            "",
            "[]",
            "txt",
            "text unsigned",
            "decimal(x)",
            "decimal(1,2",
        ] {
            let e = expected_type(text).unwrap_err();
            assert!(e.contains("is not a type"), "{text}: {e}");
        }
    }

    #[test]
    fn a_loose_type_stands_for_its_kind_and_no_other() {
        let zoned = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        let list = DataType::List(Arc::new(Field::new_list_field(zoned.clone(), true)));
        let price = DataType::Decimal128(10, 2);
        for (expected, actual, same) in [
            ("timestamp", &zoned, true),
            ("timestamp[]", &list, true),
            ("timestamp", &list, false),
            ("decimal", &price, true),
            ("decimal(10, 2)", &price, true),
            ("decimal(10, 3)", &price, false),
            ("bigint", &DataType::Int32, false),
            ("text", &DataType::Utf8View, true),
        ] {
            assert_eq!(is_type(expected, &type_name(actual)), same, "{expected}");
        }
        let naive = DataType::Timestamp(TimeUnit::Microsecond, None);
        assert!(!is_type("timestamptz", &type_name(&naive)));
    }
}
