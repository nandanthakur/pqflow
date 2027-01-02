//! `[sources]`: files, and the connectors that a `type` names. `parse` reads them.
//!
//! The messages for a bad entry are pinned in `tests/it/source_config.rs`, with the text
//! the run state saves for each file format.

mod encoding;
mod file_columns;
mod file_format;
mod layout;
mod parse;
mod written;
mod xml_rows;

pub use encoding::Encoding;
pub use file_format::FileFormat;
pub(crate) use file_format::FileOf;
pub(crate) use layout::found;
pub use layout::{Layout, Place};
pub(super) use parse::sources;
pub use written::Written;
pub use xml_rows::{XmlPath, XmlRows, XmlValue};

use crate::project::connector;
use crate::storage::folder_files::{subfolders_are_read, Wanted};
use crate::util::wildcard;
use datafusion::arrow::datatypes::DataType;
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
    /// How old its newest row may be.
    pub freshness: Option<ColumnFreshness>,
    /// As in `FileSource`.
    pub sample_by: Option<SampleBy>,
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
    /// Of text only: the types that aren't guessed, by the name of their column.
    pub columns: BTreeMap<String, DataType>,
    /// The columns that `columns` has as text and that are converted to this type, with how
    /// their values are written.
    pub formats: BTreeMap<String, (DataType, Written)>,
    /// The name of a column with the file that each row comes from.
    pub file_name: Option<String>,
    /// CSV and JSON only: `None` for UTF-8.
    pub encoding: Option<Encoding>,
    /// Whether to read a folder that is a Delta or Iceberg table as it is, with the files that
    /// no longer count. Not in the run state, as it changes no row of what can be read.
    pub all_files: bool,
    /// What `run --sample` goes by, where the source doesn't make that clear.
    pub sample_by: Option<SampleBy>,
    /// A folder only: the pattern that the names of its files fit (`util::wildcard`). Without
    /// one, they end as the format's files do.
    pub files: Option<String>,
    /// CSV, `fixed` and XML only.
    pub layout: Layout,
}

/// Which rows of a source `run --sample` takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SampleBy {
    /// The last ones by this column of dates or times.
    Column(String),
    /// All of them (`sample_by = false`), as of a list that the others are joined to.
    All,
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

    /// Whether the source reads the file at `below`, its path from the source's folder down,
    /// such as `x/a.csv`. A source that is itself a file is at "", whatever it is called.
    ///
    /// Without `compression`, a folder with files of two kinds is an error. A run has to find
    /// it, so each kind counts.
    pub(crate) fn reads(&self, below: &str) -> bool {
        if below.is_empty() {
            return true;
        }
        if let Some(pattern) = &self.files {
            return subfolders_are_read(below) && wildcard::fits(pattern, below);
        }
        let name = below.rsplit('/').next().unwrap_or(below);
        // `~$budget.xlsx` is the lock Excel keeps next to an open workbook.
        let is_lock = self.format == SourceFormat::Excel && name.starts_with("~$");
        let is_kind = |kind: &Compression| match self.format {
            format if format.has_text() => self.compression.is_none_or(|c| c == *kind),
            _ => *kind == Compression::None,
        };
        let mut names = Compression::ALL
            .into_iter()
            .filter(is_kind)
            .filter_map(|kind| name.strip_suffix(kind.extension()));
        let extensions = self.format.extensions();
        !is_lock
            && subfolders_are_read(below)
            && names.any(|name| extensions.iter().any(|e| name.ends_with(e)))
    }

    /// How the names of a folder's files end, unless `files` says what they are called.
    pub(crate) fn suffix(&self, compression: Compression) -> String {
        let extension = self.format.extensions()[0];
        format!("{extension}{}", compression.extension())
    }

    /// The files of a folder for a reader that goes by `suffix`.
    pub(crate) fn wanted<'a>(&'a self, suffix: &'a str) -> Wanted<'a> {
        Wanted {
            suffix,
            pattern: self.files.as_deref(),
            all_files: self.all_files,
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
            if keep(name) {
                continue;
            }
            match source {
                Source::File(file) => file.freshness = None,
                Source::Connector(connector) => connector.freshness = None,
            }
        }
    }

    /// A source that needs the rows of another needs it to be there, and not to need its own.
    fn can_open_each_other(&self) -> Result<(), String> {
        let needs = |name: &str| self.get(name)?.connector()?.source.reads_source();
        for name in self.keys() {
            let mut last = name.as_str();
            // More steps than there are sources come back to one of them.
            for step in 0.. {
                let Some(next) = needs(last) else {
                    break;
                };
                if !self.contains_key(next) {
                    return Err(format!(
                        "source '{last}' needs the source \"{next}\", which is not in [sources]"
                    ));
                }
                if self
                    .get(next)
                    .and_then(Source::connector)
                    .is_some_and(|c| c.source.keeps().is_some())
                {
                    return Err(format!(
                        "source '{last}' needs all rows of '{next}', whose each has keep = true"
                    ));
                }
                if step == self.len() {
                    return Err(format!(
                        "source '{name}' needs its own rows, through '{next}'"
                    ));
                }
                last = next;
            }
        }
        Ok(())
    }

    /// Whether any source sets a `freshness` limit.
    pub(crate) fn any_freshness(&self) -> bool {
        self.values().any(|source| match source {
            Source::File(file) => file.freshness.is_some(),
            Source::Connector(connector) => connector.freshness.is_some(),
        })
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
    /// Text with a line for each row, and columns that are always at the same place in it.
    Fixed,
    /// A row is an element, and its values are in it and around it.
    Xml,
}

impl SourceFormat {
    const NAMES: &'static str = "parquet, csv, json, arrow, excel, fixed or xml";

    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "parquet" => Self::Parquet,
            "csv" => Self::Csv,
            "json" => Self::Json,
            "arrow" => Self::Arrow,
            "excel" => Self::Excel,
            "fixed" => Self::Fixed,
            "xml" => Self::Xml,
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
            Self::Fixed => "fixed",
            Self::Xml => "xml",
        }
    }

    /// How the names of the files that a folder source reads end, before a compression's
    /// extension. Unlike `named`, which only guesses, this is exact.
    pub(crate) fn extensions(self) -> &'static [&'static str] {
        match self {
            Self::Parquet => &[".parquet"],
            Self::Csv => &[".csv"],
            Self::Json => &[".json"],
            Self::Arrow => &[".arrow"],
            Self::Excel => &[".xlsx", ".xls", ".xlsb", ".ods"],
            Self::Fixed => &[".txt"],
            Self::Xml => &[".xml"],
        }
    }

    /// Whether its files are text, which can have an encoding and be compressed as a whole.
    pub(crate) fn has_text(self) -> bool {
        matches!(self, Self::Csv | Self::Json | Self::Fixed | Self::Xml)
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
            "xml" => Self::Xml,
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

/// The `freshness` of a source that isn't a file: how old the newest date or time in a column
/// may be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnFreshness {
    pub column: String,
    pub within: Freshness,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn reads(format: SourceFormat, compression: Option<Compression>, below: &str) -> bool {
        let source = FileSource {
            path: "in".to_string(),
            freshness: None,
            format,
            has_header: true,
            sheet: None,
            delimiter: b',',
            compression,
            columns: BTreeMap::new(),
            formats: BTreeMap::new(),
            file_name: None,
            encoding: None,
            all_files: false,
            sample_by: None,
            files: None,
            layout: Layout::default(),
        };
        source.reads(below)
    }

    #[test]
    fn a_folder_reads_the_files_of_its_format() {
        use SourceFormat::*;
        for (format, extension) in [
            (Parquet, "parquet"),
            (Csv, "csv"),
            (Json, "json"),
            (Arrow, "arrow"),
            (Excel, "xlsx"),
            (Excel, "ods"),
        ] {
            for (file, expected) in [
                (format!("a.{extension}"), true),
                (format!("_a.{extension}"), true),
                (format!("x/_d=1/a.{extension}"), true),
                (format!("x/_tmp/a.{extension}"), false),
                (format!("a.{extension}.tmp"), false),
                (format!("a.{}", extension.to_uppercase()), false),
                (format!("~$a.{extension}"), format != Excel),
                (".DS_Store".to_string(), false),
                ("a.txt".to_string(), false),
                (String::new(), true),
            ] {
                assert_eq!(reads(format, None, &file), expected, "{format:?} '{file}'");
            }
        }
    }

    #[test]
    fn a_folder_reads_the_compression_that_is_set_or_any() {
        use SourceFormat::*;
        let gzip = Some(Compression::Gzip);
        for (format, compression, file, expected) in [
            (Csv, None, "a.csv.gz", true),
            (Json, None, "a.json.zst", true),
            (Csv, gzip, "a.csv.gz", true),
            (Csv, gzip, "a.csv", false),
            (Csv, gzip, "a.csv.zst", false),
            (Csv, Some(Compression::None), "a.csv", true),
            (Csv, Some(Compression::None), "a.csv.gz", false),
            (Csv, None, "a.json.gz", false),
            (Parquet, None, "a.parquet.gz", false),
        ] {
            let read = reads(format, compression, file);
            assert_eq!(read, expected, "{format:?} {compression:?} {file}");
        }
    }
}
