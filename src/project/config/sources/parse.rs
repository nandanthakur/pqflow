//! Reads a `[sources]` entry, with one parser per kind of source.

use super::{
    Compression, FileSource, Freshness, SheetCache, SheetSource, Source, SourceFormat, Sources,
};
use crate::database::{Database, DatabaseType, TYPES};
use datafusion::arrow::datatypes::DataType;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

const SHEET_TYPE: &str = "google_sheet";

/// Every `type` a source takes.
fn type_names() -> impl Iterator<Item = &'static str> {
    TYPES.iter().map(|t| t.name).chain([SHEET_TYPE])
}

/// `"a", "b" <word> "c"`.
fn quoted_list(names: impl Iterator<Item = &'static str>, word: &str) -> String {
    let mut names: Vec<String> = names.map(|name| format!("\"{name}\"")).collect();
    let last = names.pop().unwrap_or_default();
    match names.is_empty() {
        true => last,
        false => format!("{} {word} {last}", names.join(", ")),
    }
}

/// One `[sources]` entry. Errors name the source.
fn parse_source(name: &str, value: toml::Value) -> Result<Source, String> {
    let parsed = match value {
        toml::Value::String(path) => {
            parse_file(&toml::Table::from_iter([("path".into(), path.into())])).map(Source::File)
        }
        toml::Value::Table(table) => match table.get("type") {
            Some(kind) => parse_typed(kind, &table),
            None => parse_file(&table).map(Source::File),
        },
        other => Err(format!(
            "expected a path or a table, got {}",
            other.type_str()
        )),
    };
    parsed.map_err(|e| format!("source '{name}': {e}"))
}

/// A source table with a `type` key: a database table or a Google Sheet.
fn parse_typed(kind: &toml::Value, table: &toml::Table) -> Result<Source, String> {
    match kind {
        toml::Value::String(t) if t == SHEET_TYPE => parse_sheet(table).map(Source::Sheet),
        toml::Value::String(t) => match DatabaseType::find(t) {
            Some(kind) => parse_database(kind, table).map(Source::Database),
            None => Err(format!(
                "type \"{t}\" is not supported; the supported types are {}",
                quoted_list(type_names(), "and")
            )),
        },
        other => Err(format!(
            "type must be a string ({}), got {}",
            quoted_list(type_names(), "or"),
            other.type_str()
        )),
    }
}

fn parse_sheet(table: &toml::Table) -> Result<SheetSource, String> {
    for key in table.keys() {
        match key.as_str() {
            "type" | "url" | "sheet" => {}
            "freshness" => {
                return Err(
                    "freshness does not apply to a google_sheet source: a sheet has no file age \
                     to check"
                        .into(),
                )
            }
            other => {
                return Err(format!(
                    "\"{other}\" does not apply to a google_sheet source; it takes only type, \
                     url and sheet"
                ))
            }
        }
    }
    let url = match table.get("url") {
        Some(toml::Value::String(url)) => url,
        Some(other) => return Err(format!("url must be a string, got {}", other.type_str())),
        None => return Err("a google_sheet source needs a url".into()),
    };
    let sheet = match table.get("sheet") {
        None => None,
        Some(toml::Value::String(title)) if !title.is_empty() => Some(title.clone()),
        Some(toml::Value::String(_)) => return Err("sheet is empty".into()),
        Some(other) => {
            return Err(format!(
                "sheet must be a tab title string, got {}",
                other.type_str()
            ))
        }
    };
    SheetSource::parse(url, sheet)
}

/// A table of a database: `{ type = "postgres", connection, table }`, and `columns` where
/// they can be declared.
fn parse_database(kind: &'static DatabaseType, table: &toml::Table) -> Result<Database, String> {
    let kind_name = kind.name;
    let takes = match kind.column_type() {
        Some(_) => "type, connection, table and columns",
        None => "type, connection and table",
    };
    for key in [
        "path",
        "format",
        "compression",
        "has_header",
        "delimiter",
        "freshness",
    ] {
        if table.contains_key(key) {
            return Err(format!(
                "{key} does not apply to a {kind_name} source; it takes only {takes}"
            ));
        }
    }
    let text = |key: &str| match table.get(key) {
        Some(toml::Value::String(text)) => Ok(text.clone()),
        Some(other) => Err(format!("{key} must be a string, got {}", other.type_str())),
        None => Err(format!("a {kind_name} source needs a {key}")),
    };
    let connection = text("connection")?;
    let columns = declared_columns(kind, table.get("columns"))?;
    let table = text("table")?;
    if kind.takes_any_name() {
        if table.is_empty() || table.contains('\0') {
            return Err("table must be the name of a collection".into());
        }
    } else if !is_table_name(&table) {
        return Err(format!(
            "table \"{table}\" must be an identifier (letters, digits and _, not starting \
             with a digit), optionally prefixed with one schema name and a dot"
        ));
    }
    let at = kind.locate(&connection)?;
    Ok(Database {
        kind,
        table,
        columns,
        at,
    })
}

/// `columns = { name = "type" }`, in the order of their names; none when it is absent.
fn declared_columns(
    kind: &DatabaseType,
    columns: Option<&toml::Value>,
) -> Result<Vec<(String, DataType)>, String> {
    let Some(columns) = columns else {
        return Ok(Vec::new());
    };
    let column_type = kind.column_type().ok_or_else(|| {
        format!(
            "columns does not apply to a {} source: its tables have columns of their own",
            kind.name
        )
    })?;
    let columns = match columns {
        toml::Value::Table(columns) if !columns.is_empty() => columns,
        toml::Value::Table(_) => return Err("columns is empty".into()),
        other => {
            return Err(format!(
                "columns must be a table such as {{ id = \"bigint\" }}, got {}",
                other.type_str()
            ))
        }
    };
    columns
        .iter()
        .map(|(name, declared)| {
            let text = declared.as_str().ok_or_else(|| {
                let got = declared.type_str();
                format!("column \"{name}\" must have a type in quotes, got {got}")
            })?;
            let data_type = column_type(text).map_err(|e| format!("column \"{name}\": {e}"))?;
            Ok((name.clone(), data_type))
        })
        .collect()
}

fn parse_file(table: &toml::Table) -> Result<FileSource, String> {
    let path = file_path(table)?;
    let freshness = file_freshness(table)?;
    let compression = file_compression(table)?;
    let format = file_format(table, &path, compression)?;
    check_keys_apply(table, format)?;
    let sheet = match table.get("sheet") {
        None => None,
        Some(toml::Value::String(sheet)) if !sheet.is_empty() => Some(sheet.clone()),
        Some(_) => return Err("sheet must be the name of a sheet".into()),
    };
    let has_header = match table.get("has_header") {
        None => true,
        Some(toml::Value::Boolean(b)) => *b,
        Some(other) => {
            return Err(format!(
                "has_header must be true or false, got {}",
                other.type_str()
            ))
        }
    };
    Ok(FileSource {
        path,
        freshness,
        format,
        has_header,
        sheet,
        delimiter: file_delimiter(table)?,
        compression,
    })
}

/// The `path` of a file source, once the table is known to describe one.
fn file_path(table: &toml::Table) -> Result<String, String> {
    const KEYS: [&str; 10] = [
        "path",
        "freshness",
        "format",
        "has_header",
        "delimiter",
        "compression",
        "sheet",
        "type",
        "connection",
        "table",
    ];
    if let Some(key) = table.keys().find(|k| !KEYS.contains(&k.as_str())) {
        return Err(format!(
            "unknown key \"{key}\"; expected path, freshness, format, compression, has_header, \
             delimiter, sheet, type, connection or table"
        ));
    }
    if table.contains_key("connection") || table.contains_key("table") {
        return Err(format!(
            "connection and table need a type ({}); a file source needs a path",
            quoted_list(TYPES.iter().map(|t| t.name), "or")
        ));
    }
    let path = match table.get("path") {
        Some(toml::Value::String(path)) => path.clone(),
        Some(other) => return Err(format!("path must be a string, got {}", other.type_str())),
        None => return Err("a source table needs a path".into()),
    };
    // Not quoted: a database URL usually holds a password.
    let scheme = path.split_once("://").map(|(scheme, _)| scheme);
    if scheme.is_some_and(|s| TYPES.iter().any(|t| t.schemes().contains(&s))) {
        let servers = TYPES.iter().filter(|t| !t.schemes().is_empty());
        return Err(format!(
            "a database URL is not a path; use {{ type = {}, connection = \"...\", \
             table = \"...\" }}",
            quoted_list(servers.map(|t| t.name), "or")
        ));
    }
    if crate::storage::web::is_web(&path) {
        crate::storage::web::validate(&path).map_err(|e| format!("the source {e}"))?;
    }
    Ok(path)
}

fn file_freshness(table: &toml::Table) -> Result<Option<Freshness>, String> {
    match table.get("freshness") {
        None => Ok(None),
        Some(toml::Value::String(text)) => Freshness::parse(text).map(Some).ok_or_else(|| {
            format!(
                "freshness \"{text}\" is not a duration; use a whole number above zero with \
                 h, hours, day or days, such as \"24h\" or \"3 days\""
            )
        }),
        Some(other) => Err(format!(
            "freshness must be a string, got {}",
            other.type_str()
        )),
    }
}

fn file_compression(table: &toml::Table) -> Result<Option<Compression>, String> {
    match table.get("compression") {
        None => Ok(None),
        Some(toml::Value::String(text)) => Compression::parse(text).map(Some).ok_or_else(|| {
            format!(
                "compression \"{text}\" is not supported; use {}",
                Compression::NAMES
            )
        }),
        Some(other) => Err(format!(
            "compression must be a string ({}), got {}",
            Compression::NAMES,
            other.type_str()
        )),
    }
}

/// The `format` key, else what the path's name says. `compression` is the key
/// as written; the name can say that too, and only CSV and JSON take one.
fn file_format(
    table: &toml::Table,
    path: &str,
    compression: Option<Compression>,
) -> Result<SourceFormat, String> {
    let compressed = compression.unwrap_or_else(|| Compression::guess(path)) != Compression::None;
    let format = match table.get("format") {
        None if compressed => SourceFormat::named(path).ok_or(
            "the name of a compressed file does not say its format; \
             set format = \"csv\" or \"json\"",
        )?,
        None => SourceFormat::guess(path),
        Some(toml::Value::String(text)) => SourceFormat::parse(text).ok_or_else(|| {
            format!(
                "format \"{text}\" is not supported; use {}",
                SourceFormat::NAMES
            )
        })?,
        Some(other) => {
            return Err(format!(
                "format must be a string ({}), got {}",
                SourceFormat::NAMES,
                other.type_str()
            ))
        }
    };
    if (compression.is_some() || compressed)
        && !matches!(format, SourceFormat::Csv | SourceFormat::Json)
    {
        return Err(format!(
            "compression only applies to csv and json sources, but this one is {}",
            format.name()
        ));
    }
    Ok(format)
}

/// Refuse a key that means nothing for `format`.
fn check_keys_apply(table: &toml::Table, format: SourceFormat) -> Result<(), String> {
    let (csv, excel) = (format == SourceFormat::Csv, format == SourceFormat::Excel);
    for (key, applies, to) in [
        ("has_header", csv || excel, "csv and excel"),
        ("delimiter", csv, "csv"),
        ("sheet", excel, "excel"),
    ] {
        if table.contains_key(key) && !applies {
            return Err(format!(
                "{key} only applies to {to} sources, but this one is {}",
                format.name()
            ));
        }
    }
    Ok(())
}

fn file_delimiter(table: &toml::Table) -> Result<u8, String> {
    match table.get("delimiter") {
        None => Ok(b','),
        Some(toml::Value::String(text)) if text.len() == 1 && text.is_ascii() => {
            Ok(text.as_bytes()[0])
        }
        Some(toml::Value::String(text)) => Err(format!(
            "delimiter \"{text}\" must be exactly one ASCII character"
        )),
        Some(other) => Err(format!(
            "delimiter must be a one-character string, got {}",
            other.type_str()
        )),
    }
}

pub(crate) fn is_table_name(text: &str) -> bool {
    let identifier = |part: &str| {
        part.chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    let mut parts = text.split('.');
    let (first, second, rest) = (parts.next(), parts.next(), parts.next());
    rest.is_none() && first.is_some_and(identifier) && second.is_none_or(identifier)
}

pub(in crate::project::config) fn sources<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Sources, D::Error> {
    let all = BTreeMap::<String, toml::Value>::deserialize(d)?
        .into_iter()
        .map(|(name, value)| parse_source(&name, value).map(|source| (name, source)))
        .collect::<Result<_, _>>()
        .map_err(D::Error::custom)?;
    Ok(Sources {
        all,
        fetched: SheetCache::default(),
    })
}
