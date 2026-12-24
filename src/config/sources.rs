//! `[sources]`: files, database tables and Google Sheets. `parse` reads them.
//!
//! The messages for a bad entry are pinned in `tests/it/source_config.rs`, with the text
//! the run state saves for each file format.

mod parse;

pub(crate) use parse::is_table_name;
pub(super) use parse::sources;

use crate::config::Connection;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Deref;
use std::time::Duration;

/// A `[sources]` entry, by the kind of thing it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    File(FileSource),
    Database(Database),
    Sheet(SheetSource),
}

impl Source {
    pub fn file(&self) -> Option<&FileSource> {
        match self {
            Self::File(file) => Some(file),
            Self::Database(_) | Self::Sheet(_) => None,
        }
    }

    pub fn database(&self) -> Option<&Database> {
        match self {
            Self::Database(database) => Some(database),
            Self::File(_) | Self::Sheet(_) => None,
        }
    }

    pub fn sheet(&self) -> Option<&SheetSource> {
        match self {
            Self::Sheet(sheet) => Some(sheet),
            Self::File(_) | Self::Database(_) => None,
        }
    }

    /// The file, folder or address the source reads, as written; `None` for a
    /// sheet and for a table on a server.
    pub fn path(&self) -> Option<&str> {
        match self {
            Self::File(file) => Some(&file.path),
            Self::Database(database) => database.path(),
            Self::Sheet(_) => None,
        }
    }
}

/// A file, or a folder of them: local, in a bucket or at a web address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSource {
    pub path: String,
    /// How old the newest file may be.
    pub freshness: Option<Freshness>,
    /// Given in `format`, else guessed from the path's extension.
    pub format: SourceFormat,
    /// CSV and Excel only.
    pub has_header: bool,
    /// Excel only: the sheet to read, the first one when unset.
    pub sheet: Option<String>,
    /// CSV only: one ASCII byte.
    pub delimiter: u8,
    /// CSV and JSON only: as written in `compression`. Unset, a single file's
    /// compression is guessed from its name (`FileSource::configured`).
    pub compression: Option<Compression>,
}

/// One table of a database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    pub kind: DatabaseKind,
    /// An identifier, optionally prefixed with `schema.`.
    pub table: String,
    pub at: DatabaseAt,
}

/// Where a database is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseAt {
    /// A local file, as written.
    File(String),
    Server(Connection),
}

impl Database {
    /// The database's file; a server has none.
    pub fn path(&self) -> Option<&str> {
        match &self.at {
            DatabaseAt::File(path) => Some(path),
            DatabaseAt::Server(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseKind {
    Postgres,
    Mysql,
    Sqlite,
}

impl DatabaseKind {
    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "postgres" => Self::Postgres,
            "mysql" => Self::Mysql,
            "sqlite" => Self::Sqlite,
            _ => return None,
        })
    }

    /// The `type` value, which is also the Cargo feature.
    pub fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Mysql => "mysql",
            Self::Sqlite => "sqlite",
        }
    }

    pub fn title(self) -> &'static str {
        match self {
            Self::Postgres => "Postgres",
            Self::Mysql => "MySQL",
            Self::Sqlite => "SQLite",
        }
    }

    pub fn schemes(self) -> &'static [&'static str] {
        match self {
            Self::Postgres => &["postgres", "postgresql"],
            Self::Mysql => &["mysql"],
            Self::Sqlite => &[],
        }
    }

    pub fn default_port(self) -> u16 {
        match self {
            Self::Mysql => 3306,
            _ => 5432,
        }
    }

    pub fn ssl_modes(self) -> &'static [&'static str] {
        match self {
            Self::Postgres => &["disable", "prefer", "require", "verify-ca", "verify-full"],
            Self::Mysql => &["disabled", "preferred", "required"],
            Self::Sqlite => &[],
        }
    }
}

impl FileSource {
    /// The compression the source is set to read: the `compression` key, else
    /// the guess from a single file's name. A folder is never guessed.
    pub fn configured(&self, single_file: bool) -> Compression {
        match self.compression {
            Some(compression) => compression,
            None if single_file => Compression::guess(&self.path),
            None => Compression::None,
        }
    }
}

/// How a CSV or JSON source's files are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    None,
    Gzip,
    Bzip2,
    Xz,
    Zstd,
}

impl Compression {
    pub const ALL: [Self; 5] = [Self::None, Self::Gzip, Self::Bzip2, Self::Xz, Self::Zstd];

    const NAMES: &'static str = "none, gzip, bzip2, xz or zstd";

    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "none" => Self::None,
            "gzip" => Self::Gzip,
            "bzip2" => Self::Bzip2,
            "xz" => Self::Xz,
            "zstd" => Self::Zstd,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Bzip2 => "bzip2",
            Self::Xz => "xz",
            Self::Zstd => "zstd",
        }
    }

    /// The file name extension, with its dot; empty for none.
    pub fn extension(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Gzip => ".gz",
            Self::Bzip2 => ".bz2",
            Self::Xz => ".xz",
            Self::Zstd => ".zst",
        }
    }

    pub fn to_file_compression(self) -> FileCompressionType {
        match self {
            Self::None => FileCompressionType::UNCOMPRESSED,
            Self::Gzip => FileCompressionType::GZIP,
            Self::Bzip2 => FileCompressionType::BZIP2,
            Self::Xz => FileCompressionType::XZ,
            Self::Zstd => FileCompressionType::ZSTD,
        }
    }

    /// The compression a file name's last extension names, case-insensitively.
    /// A path ending in `/` is a folder and names none.
    pub fn guess(path: &str) -> Self {
        if path.ends_with('/') {
            return Self::None;
        }
        let last = path.rsplit('/').next().unwrap_or("");
        let Some((_, ext)) = last.rsplit_once('.') else {
            return Self::None;
        };
        match ext.to_ascii_lowercase().as_str() {
            "gz" => Self::Gzip,
            "bz2" => Self::Bzip2,
            "xz" => Self::Xz,
            "zst" => Self::Zstd,
            _ => Self::None,
        }
    }
}

/// Every `[sources]` entry, by name.
#[derive(Debug, Default)]
pub struct Sources {
    all: BTreeMap<String, Source>,
    /// The sheets fetched so far by this command (one fetch per sheet).
    pub fetched: SheetCache,
}

impl Deref for Sources {
    type Target = BTreeMap<String, Source>;

    fn deref(&self) -> &Self::Target {
        &self.all
    }
}

impl Sources {
    pub fn files(&self) -> impl Iterator<Item = (&String, &FileSource)> {
        self.iter().filter_map(|(n, s)| Some((n, s.file()?)))
    }

    pub fn databases(&self) -> impl Iterator<Item = (&String, &Database)> {
        self.iter().filter_map(|(n, s)| Some((n, s.database()?)))
    }

    pub fn sheets(&self) -> impl Iterator<Item = (&String, &SheetSource)> {
        self.iter().filter_map(|(n, s)| Some((n, s.sheet()?)))
    }

    pub fn sheet(&self, name: &str) -> Option<&SheetSource> {
        self.get(name)?.sheet()
    }
}

/// A Google Sheet source: one tab of a spreadsheet. `url` is only read for its
/// spreadsheet id and `gid`; it is never requested.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SheetSource {
    /// As written, after `${NAME}` expansion.
    pub url: String,
    pub id: String,
    /// The tab's `#gid=N` in the url.
    pub gid: Option<u64>,
    /// A tab title; wins over the `gid`.
    pub sheet: Option<String>,
}

const SHEET_URL_PREFIX: &str = "https://docs.google.com/spreadsheets/d/";

impl SheetSource {
    /// `url` must be `https://docs.google.com/spreadsheets/d/<id>/...`, with an
    /// optional `gid=N` in the fragment or the query.
    pub fn parse(url: &str, sheet: Option<String>) -> Result<Self, String> {
        let rest = url.strip_prefix(SHEET_URL_PREFIX).ok_or_else(|| {
            format!("url must start with {SHEET_URL_PREFIX} followed by the spreadsheet id")
        })?;
        let (before_fragment, fragment) = match rest.split_once('#') {
            Some((before, fragment)) => (before, Some(fragment)),
            None => (rest, None),
        };
        let (path, query) = match before_fragment.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (before_fragment, None),
        };
        let id = path.split('/').next().unwrap_or("");
        if id.is_empty() {
            return Err(format!(
                "url has no spreadsheet id after {SHEET_URL_PREFIX}"
            ));
        }
        // The id goes into a request path, so it may hold only what Google ids hold.
        if !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err("url has a spreadsheet id with characters Google ids never have".into());
        }
        let gid_in = |part: Option<&str>| {
            part?
                .split('&')
                .find_map(|pair| pair.strip_prefix("gid="))
                .map(str::to_string)
        };
        let gid = match gid_in(fragment).or_else(|| gid_in(query)) {
            None => None,
            Some(text) => Some(
                text.parse::<u64>()
                    .map_err(|_| format!("url has gid=\"{text}\", which is not a whole number"))?,
            ),
        };
        Ok(Self {
            url: url.to_string(),
            id: id.to_string(),
            gid,
            sheet,
        })
    }
}

/// The sheets a command has fetched, by source name. A failed fetch is kept as
/// its message, so a second ask gets the same answer without another request.
#[derive(Debug, Default)]
pub struct SheetCache(
    pub tokio::sync::Mutex<BTreeMap<String, Result<datafusion::arrow::array::RecordBatch, String>>>,
);

/// How a source's files are read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceFormat {
    #[default]
    Parquet,
    Csv,
    Json,
    Arrow,
    /// Any workbook `calamine` reads, OpenDocument included.
    Excel,
}

impl SourceFormat {
    const NAMES: &'static str = "parquet, csv, json, arrow or excel";

    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "parquet" => Self::Parquet,
            "csv" => Self::Csv,
            "json" => Self::Json,
            "arrow" => Self::Arrow,
            "excel" => Self::Excel,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Arrow => "arrow",
            Self::Excel => "excel",
        }
    }

    /// The format a path's last component names, Parquet when it names none.
    pub fn guess(path: &str) -> Self {
        Self::named(path).unwrap_or(Self::Parquet)
    }

    /// The format named by the extension before any compression extension.
    pub fn named(path: &str) -> Option<Self> {
        let last = path.trim_end_matches('/').rsplit('/').next().unwrap_or("");
        let last = match Compression::guess(path) {
            Compression::None => last,
            compression => &last[..last.len() - compression.extension().len()],
        };
        let (_, ext) = last.rsplit_once('.')?;
        Some(match ext.to_ascii_lowercase().as_str() {
            "csv" => Self::Csv,
            "json" | "ndjson" | "jsonl" => Self::Json,
            "arrow" | "ipc" => Self::Arrow,
            "xlsx" | "xls" | "xlsb" | "ods" => Self::Excel,
            "parquet" => Self::Parquet,
            _ => return None,
        })
    }
}

/// A `freshness` limit, with the text as written for the report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Freshness {
    pub limit: Duration,
    pub text: String,
}

impl Freshness {
    /// `24h`, `6 hours`, `1 hour`, `3 days` or `1 day`: a whole number above zero.
    pub fn parse(text: &str) -> Option<Self> {
        let (n, unit) = match text.strip_suffix('h') {
            Some(n) => (n, "h"),
            None => text.split_once(' ')?,
        };
        if !n.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let n: u64 = n.parse().ok().filter(|n| *n > 0)?;
        let unit_secs: u64 = match unit {
            "h" | "hours" => 3600,
            "hour" if n == 1 => 3600,
            "days" => 86400,
            "day" if n == 1 => 86400,
            _ => return None,
        };
        Some(Self {
            limit: Duration::from_secs(n.checked_mul(unit_secs)?),
            text: text.to_string(),
        })
    }
}
