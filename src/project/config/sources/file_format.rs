//! What `format`, `compression`, `has_header` and `delimiter` say of a file, and what its name
//! says when they don't. A source and a destination read them the same way, so what is
//! published can be read back with the same settings.

use super::{Compression, SourceFormat};

/// How a file is written down.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileFormat {
    pub format: SourceFormat,
    /// As written: a file's name can say it too (`compression_of`).
    pub compression: Option<Compression>,
    pub has_header: bool,
    /// One ASCII byte.
    pub delimiter: u8,
}

/// Whose settings they are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileOf {
    Source,
    /// pqflow can't write Excel, and the name must say the format when `format` doesn't.
    Destination,
}

impl FileOf {
    fn plural(self) -> &'static str {
        match self {
            Self::Source => "sources",
            Self::Destination => "destinations",
        }
    }

    fn text_formats(self) -> &'static str {
        match self {
            Self::Source => "csv, json, fixed and xml",
            Self::Destination => "csv and json",
        }
    }

    fn formats(self) -> &'static str {
        match self {
            Self::Source => SourceFormat::NAMES,
            Self::Destination => "parquet, csv, json or arrow",
        }
    }
}

impl FileFormat {
    /// Reads the keys that `table` sets for the file at `path`.
    pub(crate) fn read(table: &toml::Table, path: &str, of: FileOf) -> Result<Self, String> {
        let compression = compression(table)?;
        let format = format(table, path, compression, of)?;
        check_keys_apply(table, format, of)?;
        Ok(Self {
            format,
            compression,
            has_header: flag(table, "has_header", true)?,
            delimiter: delimiter(table)?,
        })
    }
}

fn compression(table: &toml::Table) -> Result<Option<Compression>, String> {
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
fn format(
    table: &toml::Table,
    path: &str,
    compression: Option<Compression>,
    of: FileOf,
) -> Result<SourceFormat, String> {
    let compressed = compression.unwrap_or_else(|| Compression::guess(path)) != Compression::None;
    let format = match table.get("format") {
        None if compressed => SourceFormat::named(path).ok_or(
            "the name of a compressed file does not say its format; \
             set format = \"csv\" or \"json\"",
        )?,
        None if of == FileOf::Destination => SourceFormat::named(path).ok_or_else(|| {
            let formats = of.formats();
            format!("the name of the file does not say its format; set format to {formats}")
        })?,
        None => SourceFormat::guess(path),
        Some(toml::Value::String(text)) => SourceFormat::parse(text)
            .ok_or_else(|| format!("format \"{text}\" is not supported; use {}", of.formats()))?,
        Some(other) => {
            return Err(format!(
                "format must be a string ({}), got {}",
                of.formats(),
                other.type_str()
            ))
        }
    };
    if of == FileOf::Destination {
        let what = match format {
            SourceFormat::Excel => Some("an Excel workbook"),
            SourceFormat::Fixed => Some("a file with fixed columns"),
            SourceFormat::Xml => Some("an XML file"),
            _ => None,
        };
        if let Some(what) = what {
            return Err(format!("{what} can't be written; use {}", of.formats()));
        }
    }
    if (compression.is_some() || compressed) && !format.has_text() {
        return Err(format!(
            "compression only applies to {} {}, but this one is {}",
            of.text_formats(),
            of.plural(),
            format.name()
        ));
    }
    Ok(format)
}

/// Refuse a key that means nothing for `format`.
fn check_keys_apply(table: &toml::Table, format: SourceFormat, of: FileOf) -> Result<(), String> {
    let (csv, excel) = (format == SourceFormat::Csv, format == SourceFormat::Excel);
    let (fixed, text) = (format == SourceFormat::Fixed, format.has_text());
    let with_header = match of {
        FileOf::Source => "csv and excel",
        FileOf::Destination => "csv",
    };
    for (key, applies, to) in [
        ("has_header", csv || excel, with_header),
        ("delimiter", csv, "csv"),
        ("columns", text, of.text_formats()),
        ("encoding", text, of.text_formats()),
        ("skip_lines", csv || fixed, "csv and fixed"),
        ("leave_out_lines", csv || fixed, "csv and fixed"),
        ("uneven_lines", csv, "csv"),
        ("rows", format == SourceFormat::Xml, "xml"),
        ("sheet", excel, "excel"),
    ] {
        if table.contains_key(key) && !applies {
            return Err(format!(
                "{key} only applies to {to} {}, but this one is {}",
                of.plural(),
                format.name()
            ));
        }
    }
    Ok(())
}

/// The key `key`, which is `true` or `false`, or `default` without it.
pub(super) fn flag(table: &toml::Table, key: &str, default: bool) -> Result<bool, String> {
    match table.get(key) {
        None => Ok(default),
        Some(toml::Value::Boolean(b)) => Ok(*b),
        Some(other) => Err(format!(
            "{key} must be true or false, got {}",
            other.type_str()
        )),
    }
}

fn delimiter(table: &toml::Table) -> Result<u8, String> {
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
