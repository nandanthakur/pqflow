//! `[sources]`: files, and the connectors that a `type` names. `parse` reads them.
//!
//! The messages for a bad entry are pinned in `tests/it/source_config.rs`, with the text
//! the run state saves for each file format.

mod file_format;
mod parse;

pub use file_format::FileFormat;
pub(crate) use file_format::FileOf;
pub(super) use parse::sources;

use crate::project::connector;
use datafusion::catalog::TableProvider;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

/// A `[sources]` entry, by the kind of thing it reads.
#[derive(Debug, Clone)]
pub enum Source {
    File(FileSource),
    Connector(Connector),
}

impl Source {
    pub fn file(&self) -> Option<&FileSource> {
        match self {
            Self::File(file) => Some(file),
            Self::Connector(_) => None,
        }
    }

    pub fn connector(&self) -> Option<&Connector> {
        match self {
            Self::Connector(connector) => Some(connector),
            Self::File(_) => None,
        }
    }

    /// The file, folder or address the source reads, as written; `None` when a connector
    /// reads no file.
    pub fn path(&self) -> Option<&str> {
        match self {
            Self::File(file) => Some(&file.path),
            Self::Connector(connector) => connector.source.file(),
        }
    }
}

/// A source with a `type`.
#[derive(Clone)]
pub struct Connector {
    /// The `type`.
    pub kind: String,
    pub source: Arc<dyn connector::Source>,
}

// What it connects to can hold a password.
impl fmt::Debug for Connector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Connector({})", self.kind)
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
#[derive(Debug, Clone, Default)]
pub struct Sources {
    all: BTreeMap<String, Source>,
    pub(crate) opened: Opened,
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

    pub fn connectors(&self) -> impl Iterator<Item = (&String, &dyn connector::Source)> {
        self.iter()
            .filter_map(|(n, s)| Some((n, s.connector()?.source.as_ref())))
    }

    /// Drop the `freshness` limit of every source that `keep` refuses.
    pub(crate) fn retain_freshness(&mut self, keep: impl Fn(&str) -> bool) {
        for (name, source) in &mut self.all {
            if let Source::File(file) = source {
                file.freshness = file.freshness.take().filter(|_| keep(name));
            }
        }
    }
}

/// The tables of the sources that read all their rows when they are opened, by source name:
/// a command opens each of them once. A failure is kept as its message, so a second ask gets
/// the same answer without another request.
#[derive(Debug, Default)]
pub(crate) struct Opened(pub(crate) tokio::sync::Mutex<BTreeMap<String, OpenedTable>>);

type OpenedTable = Result<Arc<dyn TableProvider>, String>;

/// Empty: a copy of the config is for another command, which opens the sources again.
impl Clone for Opened {
    fn clone(&self) -> Self {
        Self::default()
    }
}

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
