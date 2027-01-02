//! Reads a `[sources]` entry: a file here, and a connector with the type that it names.

use super::file_format::{flag, FileFormat, FileOf};
use super::{
    ColumnFreshness, Connector, Encoding, FileSource, Freshness, SampleBy, Source, Sources,
};
use crate::project::connector::{quoted_list, Connectors, Settings, SourceType};
use crate::util::declared_types::{declared, file_column_type, table_of};
use datafusion::arrow::datatypes::DataType;
use std::collections::BTreeMap;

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
    mut table: toml::Table,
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
    let freshness = column_freshness(&mut table)?;
    let sample_by = sample_by(&table)?;
    table.remove(SAMPLE_BY);
    let settings = Settings::new(format!("a {kind} source"), table);
    let source = source_type.parse(&settings);
    Ok(Connector {
        kind: kind.to_string(),
        source: source.map_err(|e| format!("{e:#}"))?,
        freshness,
        sample_by,
    })
}

const SAMPLE_BY: &str = "sample_by";

fn sample_by(table: &toml::Table) -> Result<Option<SampleBy>, String> {
    match table.get(SAMPLE_BY) {
        None => Ok(None),
        Some(toml::Value::Boolean(false)) => Ok(Some(SampleBy::All)),
        Some(toml::Value::String(column)) if !column.is_empty() => {
            Ok(Some(SampleBy::Column(column.clone())))
        }
        Some(_) => Err("sample_by must be the name of a column, or false".into()),
    }
}

fn parse_file(table: &toml::Table, types: &Connectors) -> Result<FileSource, String> {
    let path = file_path(table, types)?;
    let freshness = file_freshness(table)?;
    let file = FileFormat::read(table, &path, FileOf::Source)?;
    let sheet = match table.get("sheet") {
        None => None,
        Some(toml::Value::String(sheet)) if !sheet.is_empty() => Some(sheet.clone()),
        Some(_) => return Err("sheet must be the name of a sheet".into()),
    };
    let file_name = match table.get("file_name") {
        None => None,
        Some(toml::Value::String(column)) if !column.is_empty() => Some(column.clone()),
        Some(_) => return Err("file_name must be the name for a column".into()),
    };
    let files = match table.get("files") {
        None => None,
        Some(toml::Value::String(pattern)) if !pattern.is_empty() => Some(pattern.clone()),
        Some(_) => return Err("files must be a pattern for names, such as \"*.txt\"".into()),
    };
    Ok(FileSource {
        path,
        freshness,
        format: file.format,
        has_header: file.has_header,
        sheet,
        delimiter: file.delimiter,
        compression: file.compression,
        columns: columns(table)?,
        file_name,
        encoding: encoding(table)?,
        all_files: flag(table, "all_files", false)?,
        sample_by: sample_by(table)?,
        files,
    })
}

/// The `path` of a file source, once the table is known to describe one.
fn file_path(table: &toml::Table, types: &Connectors) -> Result<String, String> {
    const KEYS: [&str; 16] = [
        "path",
        "freshness",
        "format",
        "has_header",
        "delimiter",
        "compression",
        "columns",
        "file_name",
        "encoding",
        "sheet",
        "all_files",
        "sample_by",
        "files",
        "type",
        "connection",
        "table",
    ];
    if let Some(key) = table.keys().find(|k| !KEYS.contains(&k.as_str())) {
        return Err(format!(
            "unknown key \"{key}\"; expected path, freshness, format, compression, has_header, \
             delimiter, columns, file_name, encoding, sheet, all_files, sample_by, files, \
             type, connection or table"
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

fn encoding(table: &toml::Table) -> Result<Option<Encoding>, String> {
    let written = match table.get("encoding") {
        None => return Ok(None),
        Some(toml::Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    };
    Encoding::parse(&written).ok_or_else(|| {
        let names = Encoding::NAMES;
        format!("encoding \"{written}\" is not supported; use {names}")
    })
}

fn columns(table: &toml::Table) -> Result<BTreeMap<String, DataType>, String> {
    let Some(columns) = table.get("columns") else {
        return Ok(BTreeMap::new());
    };
    let typed = |(name, text): (&String, &toml::Value)| {
        Ok((name.clone(), declared(name, text, file_column_type)?))
    };
    let columns = table_of(columns).and_then(|c| c.iter().map(typed).collect());
    columns.map_err(|e: anyhow::Error| format!("{e:#}"))
}

fn file_freshness(table: &toml::Table) -> Result<Option<Freshness>, String> {
    match table.get("freshness") {
        None => Ok(None),
        Some(toml::Value::String(text)) => limit("freshness", text).map(Some),
        Some(other) => Err(format!(
            "freshness must be a string, got {}",
            other.type_str()
        )),
    }
}

fn limit(key: &str, text: &str) -> Result<Freshness, String> {
    Freshness::parse(text).ok_or_else(|| {
        format!(
            "{key} \"{text}\" is not a duration; use a whole number above zero with \
             h, hours, day or days, such as \"24h\" or \"3 days\""
        )
    })
}

/// Takes `freshness = { column, within }` out of the settings of a connector. Anything else
/// under that key stays for the type, which may have a setting of its own there.
fn column_freshness(table: &mut toml::Table) -> Result<Option<ColumnFreshness>, String> {
    let Some(toml::Value::Table(freshness)) = table.get("freshness") else {
        return Ok(None);
    };
    if let Some(key) = freshness.keys().find(|k| *k != "column" && *k != "within") {
        return Err(format!(
            "unknown key \"{key}\" in freshness; expected column and within"
        ));
    }
    let text = |key: &str| match freshness.get(key) {
        Some(toml::Value::String(text)) if !text.is_empty() => Ok(text.as_str()),
        _ => Err(format!(
            "freshness needs a {key}, such as {{ column = \"updated_at\", within = \"24h\" }}"
        )),
    };
    let freshness = ColumnFreshness {
        column: text("column")?.to_string(),
        within: limit("freshness within", text("within")?)?,
    };
    table.remove("freshness");
    Ok(Some(freshness))
}

pub(in crate::project::config) fn sources(
    entries: BTreeMap<String, toml::Value>,
    types: &Connectors,
) -> Result<Sources, String> {
    let all = entries
        .into_iter()
        .map(|(name, value)| parse_source(&name, value, types).map(|source| (name, source)))
        .collect::<Result<_, _>>()?;
    let sources = Sources { all };
    sources.can_open_each_other()?;
    Ok(sources)
}
