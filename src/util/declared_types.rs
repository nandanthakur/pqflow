//! The types that `columns` can give the columns of a source that has none of its own: one whose
//! rows are documents, and a CSV or JSON file.

use anyhow::{anyhow, bail, Result};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use std::sync::Arc;

/// The types a source may declare for a column, as messages list them.
const COLUMN_TYPES: &str =
    "text, bigint, double, decimal, decimal(p, s), boolean, timestamp, date, binary or text[]";

/// Those of a CSV or JSON file.
const FILE_TYPES: &str = "text, bigint, double, decimal, decimal(p, s), boolean, date or timestamp";

/// Digits of a `decimal` without any, which is also how a sampled decimal is read.
const BARE_DECIMAL: (u8, i8) = (38, 20);

/// The table in `columns = { name = "type" }`, in the order of its names.
pub(crate) fn table_of(columns: &toml::Value) -> Result<&toml::Table> {
    match columns {
        toml::Value::Table(columns) if !columns.is_empty() => Ok(columns),
        toml::Value::Table(_) => bail!("columns is empty"),
        other => bail!(
            "columns must be a table such as {{ id = \"bigint\" }}, got {}",
            other.type_str()
        ),
    }
}

/// The type that `declared` gives the column `name`, as `column_type` reads it.
pub(crate) fn declared(
    name: &str,
    declared: &toml::Value,
    column_type: impl Fn(&str) -> Result<DataType, String>,
) -> Result<DataType> {
    let text = declared.as_str().ok_or_else(|| {
        let got = declared.type_str();
        anyhow!("column \"{name}\" must have a type in quotes, got {got}")
    })?;
    column_type(text).map_err(|e| anyhow!("column \"{name}\": {e}"))
}

pub(crate) fn column_type(text: &str) -> Result<DataType, String> {
    let name: String = text.to_ascii_lowercase().split_whitespace().collect();
    let digits = || {
        let digits = name.strip_prefix("decimal(")?.strip_suffix(')')?;
        let (precision, scale) = digits.split_once(',').unwrap_or((digits, "0"));
        let (precision, scale) = (precision.parse().ok()?, scale.parse().ok()?);
        let fits = (1..=38).contains(&precision) && (0..=precision as i8).contains(&scale);
        fits.then_some(DataType::Decimal128(precision, scale))
    };
    Ok(match name.as_str() {
        "text" => DataType::Utf8,
        "bigint" => DataType::Int64,
        "double" => DataType::Float64,
        "decimal" => DataType::Decimal128(BARE_DECIMAL.0, BARE_DECIMAL.1),
        "boolean" => DataType::Boolean,
        // A date is an instant, like a `timestamptz` of Postgres.
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "date" => DataType::Date32,
        "binary" => DataType::Binary,
        "text[]" => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        _ => digits().ok_or(format!("\"{text}\" is not a type; use {COLUMN_TYPES}"))?,
    })
}

/// `column_type` for a column of a CSV or JSON file.
pub(crate) fn file_column_type(text: &str) -> Result<DataType, String> {
    match column_type(text) {
        // Without a zone, as one that is guessed: a file rarely says whose time it has.
        Ok(DataType::Timestamp(unit, _)) => Ok(DataType::Timestamp(unit, None)),
        Ok(DataType::Binary | DataType::List(_)) | Err(_) => Err(format!(
            "\"{text}\" is not a type of a column in a CSV or JSON file; use {FILE_TYPES}"
        )),
        Ok(data_type) => Ok(data_type),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_columns_keep_their_names_and_types() {
        let columns = "\"Odd name\" = \"Decimal(10, 2)\"\nid = \"bigint\"";
        let columns = toml::Value::Table(columns.parse().unwrap());
        let read = table_of(&columns).unwrap().iter();
        let read = read.map(|(name, text)| (name.as_str(), declared(name, text, column_type)));
        let read: Vec<_> = read.map(|(name, read)| (name, read.unwrap())).collect();
        let expected = [
            ("Odd name", DataType::Decimal128(10, 2)),
            ("id", DataType::Int64),
        ];
        assert_eq!(read, expected);
    }

    #[test]
    fn declared_types_are_read_whatever_their_case_and_spaces() {
        for (text, data_type) in [
            ("Text", DataType::Utf8),
            ("decimal", DataType::Decimal128(38, 20)),
            ("DECIMAL(10, 2)", DataType::Decimal128(10, 2)),
            ("decimal(5)", DataType::Decimal128(5, 0)),
        ] {
            assert_eq!(column_type(text), Ok(data_type), "{text}");
        }
        for text in [
            "",
            "int",
            "decimal(39, 2)",
            "decimal(5, 6)",
            "decimal(5, -1)",
            "text []x",
        ] {
            assert!(column_type(text).is_err(), "{text}");
        }
    }
}
