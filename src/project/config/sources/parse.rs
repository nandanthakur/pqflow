//! Reads a `[sources]` entry: a file here, and a connector with the type that it names.

use super::{Compression, Connector, FileSource, Freshness, Opened, Source, SourceFormat, Sources};
use crate::project::connector::{Connectors, Settings, SourceType};
use std::collections::BTreeMap;

/// `"a", "b" <word> "c"`.
fn quoted_list<'a>(names: impl Iterator<Item = &'a str>, word: &str) -> String {
    let mut names: Vec<String> = names.map(|name| format!("\"{name}\"")).collect();
    let last = names.pop().unwrap_or_default();
    match names.is_empty() {
        true => last,
        false => format!("{} {word} {last}", names.join(", ")),
    }
}

/// One `[sources]` entry. Errors name the source.
fn parse_source(name: &str, value: toml::Value, types: &Connectors) -> Result<Source, String> {
    let parsed = match value {
        toml::Value::String(path) => {
            let table = toml::Table::from_iter([("path".into(), path.into())]);
            parse_file(&table, types).map(Source::File)
        }
        toml::Value::Table(table) => match table.get("type").cloned() {
            Some(kind) => parse_connector(&kind, table, types).map(Source::Connector),
            None => parse_file(&table, types).map(Source::File),
        },
        other => Err(format!(
            "expected a path or a table, got {}",
            other.type_str()
        )),
    };
    parsed.map_err(|e| format!("source '{name}': {e}"))
}

/// A source table with a `type` key.
fn parse_connector(
    kind: &toml::Value,
    table: toml::Table,
    types: &Connectors,
) -> Result<Connector, String> {
    let names = || types.sources().map(SourceType::name);
    let kind = kind.as_str().ok_or_else(|| {
        format!(
            "type must be a string ({}), got {}",
            quoted_list(names(), "or"),
            kind.type_str()
        )
    })?;
    let source_type = types.source(kind).ok_or_else(|| {
        format!(
            "type \"{kind}\" is not supported; the supported types are {}",
            quoted_list(names(), "and")
        )
    })?;
    let settings = Settings::new(format!("a {kind} source"), table);
    let source = source_type.parse(&settings);
    Ok(Connector {
        kind: kind.to_string(),
        source: source.map_err(|e| format!("{e:#}"))?,
    })
}

fn parse_file(table: &toml::Table, types: &Connectors) -> Result<FileSource, String> {
    let path = file_path(table, types)?;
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
fn file_path(table: &toml::Table, types: &Connectors) -> Result<String, String> {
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
        let connected = types
            .sources()
            .filter(|t| t.variables().contains(&"connection"));
        return Err(format!(
            "connection and table need a type ({}); a file source needs a path",
            quoted_list(connected.map(SourceType::name), "or")
        ));
    }
    let path = match table.get("path") {
        Some(toml::Value::String(path)) => path.clone(),
        Some(other) => return Err(format!("path must be a string, got {}", other.type_str())),
        None => return Err("a source table needs a path".into()),
    };
    // Not quoted: a database URL usually holds a password.
    let scheme = path.split_once("://").map(|(scheme, _)| scheme);
    if scheme.is_some_and(|s| types.sources().any(|t| t.schemes().contains(&s))) {
        let servers = types.sources().filter(|t| !t.schemes().is_empty());
        return Err(format!(
            "a database URL is not a path; use {{ type = {}, connection = \"...\", \
             table = \"...\" }}",
            quoted_list(servers.map(SourceType::name), "or")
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

pub(in crate::project::config) fn sources(
    entries: BTreeMap<String, toml::Value>,
    types: &Connectors,
) -> Result<Sources, String> {
    let all = entries
        .into_iter()
        .map(|(name, value)| parse_source(&name, value, types).map(|source| (name, source)))
        .collect::<Result<_, _>>()?;
    Ok(Sources {
        all,
        opened: Opened::default(),
    })
}
