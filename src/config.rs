use crate::database::{has_written_password, Connection};
use crate::expand::expand;
use crate::publish::Publish;
use crate::settings::header::HeaderValue;
use anyhow::{bail, Context, Result};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::env::VarError;
use std::ops::Deref;
use std::path::Path;
use std::time::Duration;

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_output_dir")]
    pub output_dir: String,
    /// table name -> path (relative to project dir), as a string or
    /// `{ path, freshness, format, has_header, delimiter }`, or a database table
    /// or Google Sheet as `{ type, ... }`
    #[serde(deserialize_with = "sources")]
    pub sources: Sources,
    /// Per-model settings as `[models.<name>]`, plus the pre-M2 `order` list.
    #[serde(default)]
    pub models: Models,
    /// table -> column -> checks, e.g. `[tests.stg_orders] order_id = ["not_null"]`
    #[serde(default, deserialize_with = "tests")]
    pub tests: Tests,
    /// Named aggregates as `[metrics.<name>]`, run by `pqflow metric`.
    #[serde(default)]
    pub metrics: BTreeMap<String, Metric>,
    /// Model unit tests as `[unit_tests.<name>]`, run by `pqflow test`.
    #[serde(default)]
    pub unit_tests: BTreeMap<String, UnitTest>,
    /// Memory `pqflow run` may use for DataFusion's operators, such as `"2GB"`.
    #[serde(default, deserialize_with = "memory_limit")]
    pub memory_limit: Option<MemoryLimit>,
    /// The Ballista cluster large models run their SELECT on.
    #[serde(default)]
    pub cluster: Option<Cluster>,
    /// How many replaced outputs each model keeps; a model's own setting wins.
    #[serde(default, deserialize_with = "default_keep_snapshots")]
    pub keep_snapshots: u32,
    /// Parquet write defaults for every model that doesn't set its own.
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub max_row_group_size: Option<RawRows>,
    #[serde(default)]
    pub bloom_filter_columns: Option<Vec<String>>,
    #[serde(default)]
    pub statistics: Option<String>,
    #[serde(default)]
    pub max_page_rows: Option<RawRows>,
    #[serde(default)]
    pub writer_version: Option<RawText>,
    /// Only a model sets `encodings`; kept here so `pqflow.toml` can refuse it by name.
    #[serde(default)]
    pub encodings: Option<BTreeMap<String, RawText>>,
    /// `[vars]` defaults for `$key` in model SQL, as written.
    #[serde(default)]
    pub vars: BTreeMap<String, toml::Value>,
    /// The defaults with `--vars` on top; set by `load_project_with`.
    #[serde(skip)]
    pub resolved_vars: crate::vars::Values,
}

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

/// `[cluster]`: the Ballista cluster that runs the SELECT of large models.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    /// `df://host:port`.
    #[serde(deserialize_with = "scheduler")]
    pub scheduler: String,
    /// Bytes a model must read before it uses the cluster.
    #[serde(default = "default_min_input", deserialize_with = "min_input")]
    pub min_input: MemoryLimit,
}

/// A model's own `cluster` setting, which overrides the size rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterRule {
    Always,
    Never,
}

impl ClusterRule {
    pub fn name(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::Never => "never",
        }
    }
}

const DEFAULT_SCHEDULER_PORT: u16 = 50050;

fn scheduler<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let text = String::deserialize(d)?;
    // Not quoted: an address with a login in it would be printed.
    let invalid = || {
        D::Error::custom("[cluster] scheduler must be an address such as df://host:50050, without a login or path")
    };
    let address = text.strip_prefix("df://").ok_or_else(invalid)?;
    let (host, port) = match address.rsplit_once(':') {
        Some((host, port)) => (host, port.parse::<u16>().map_err(|_| invalid())?),
        None => (address, DEFAULT_SCHEDULER_PORT),
    };
    if host.is_empty() || host.contains(['/', '@', '?', '#', ' ']) {
        return Err(invalid());
    }
    Ok(format!("df://{host}:{port}"))
}

fn default_min_input() -> MemoryLimit {
    MemoryLimit {
        bytes: 10 * 1024 * 1024 * 1024,
        text: "10GB".to_string(),
    }
}

fn min_input<'de, D: Deserializer<'de>>(d: D) -> Result<MemoryLimit, D::Error> {
    let raw = RawText::deserialize(d)?;
    let (RawText::Text(got) | RawText::Other(got)) = &raw;
    match &raw {
        RawText::Text(text) => MemoryLimit::parse(text),
        RawText::Other(_) => None,
    }
    .ok_or_else(|| {
        D::Error::custom(format!(
            "[cluster] min_input must be a string such as \"10GB\" or \"512MB\", got '{got}'"
        ))
    })
}

/// A `memory_limit`, with the text as written for error messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLimit {
    pub bytes: u64,
    pub text: String,
}

impl MemoryLimit {
    /// `512MB`, `2GB` or `2 GB`: a whole number above zero, then MB or GB
    /// (1024-based), as a size that fits `u64`.
    pub fn parse(text: &str) -> Option<Self> {
        let (n, unit) = match text.split_once(' ') {
            Some(parts) => parts,
            None => text.split_at(text.find(|c: char| !c.is_ascii_digit())?),
        };
        if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let n: u64 = n.parse().ok().filter(|n| *n > 0)?;
        let unit_bytes: u64 = match unit {
            "MB" => 1024 * 1024,
            "GB" => 1024 * 1024 * 1024,
            _ => return None,
        };
        Some(Self {
            bytes: n.checked_mul(unit_bytes)?,
            text: text.to_string(),
        })
    }
}

/// A `memory_limit` value as written in `[models.<name>]`, kept raw so the
/// error for a bad one can name the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawLimit {
    Text(String),
    /// Not a string: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawLimit {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::String(text) => Self::Text(text),
            other => Self::Other(other.to_string()),
        })
    }
}

/// A setting that must be a string, as written, kept raw so the error for a
/// bad one can name its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawText {
    Text(String),
    /// Not a string: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawText {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::String(text) => Self::Text(text),
            other => Self::Other(other.to_string()),
        })
    }
}

/// A `max_row_group_size` as written, kept raw so the error for a bad one can
/// name the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawRows {
    Whole(i64),
    /// Not a whole number: the value as written, for the error.
    Other(String),
}

impl<'de> Deserialize<'de> for RawRows {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match toml::Value::deserialize(d)? {
            toml::Value::Integer(n) => Self::Whole(n),
            other => Self::Other(other.to_string()),
        })
    }
}

/// The error text for a bad limit, shared by the config and model settings.
pub fn bad_memory_limit(got: &str) -> String {
    format!("memory_limit must be a string such as \"2GB\" or \"512MB\", got '{got}'")
}

fn memory_limit<'de, D: Deserializer<'de>>(d: D) -> Result<Option<MemoryLimit>, D::Error> {
    Option::<RawLimit>::deserialize(d)?
        .map(|raw| match raw {
            RawLimit::Text(text) => {
                MemoryLimit::parse(&text).ok_or_else(|| D::Error::custom(bad_memory_limit(&text)))
            }
            RawLimit::Other(got) => Err(D::Error::custom(bad_memory_limit(&got))),
        })
        .transpose()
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
        toml::Value::String(t) if t == "google_sheet" => parse_sheet(table).map(Source::Sheet),
        toml::Value::String(t) => match DatabaseKind::parse(t) {
            Some(kind) => parse_database(kind, table).map(Source::Database),
            None => Err(format!(
                "type \"{t}\" is not supported; the supported types are \
                 \"postgres\", \"mysql\", \"sqlite\" and \"google_sheet\""
            )),
        },
        other => Err(format!(
            "type must be a string (\"postgres\", \"mysql\", \"sqlite\" or \
             \"google_sheet\"), got {}",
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

/// A table of a database: `{ type = "postgres", connection, table }`.
fn parse_database(kind: DatabaseKind, table: &toml::Table) -> Result<Database, String> {
    let kind_name = kind.name();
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
                "{key} does not apply to a {kind_name} source; it takes only type, connection and \
                 table"
            ));
        }
    }
    let text = |key: &str| match table.get(key) {
        Some(toml::Value::String(text)) => Ok(text.clone()),
        Some(other) => Err(format!("{key} must be a string, got {}", other.type_str())),
        None => Err(format!("a {kind_name} source needs a {key}")),
    };
    let connection = text("connection")?;
    let table = text("table")?;
    if !is_table_name(&table) {
        return Err(format!(
            "table \"{table}\" must be an identifier (letters, digits and _, not starting \
             with a digit), optionally prefixed with one schema name and a dot"
        ));
    }
    let at = match kind {
        DatabaseKind::Sqlite if connection.contains("://") => {
            return Err("connection must be a local file path, not a URL".into());
        }
        DatabaseKind::Sqlite => DatabaseAt::File(connection),
        DatabaseKind::Postgres | DatabaseKind::Mysql => {
            DatabaseAt::Server(Connection::parse(kind, &connection)?)
        }
    };
    Ok(Database { kind, table, at })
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
        return Err(
            "connection and table need a type (\"postgres\", \"mysql\" or \"sqlite\"); a file \
             source needs a path"
                .into(),
        );
    }
    let path = match table.get("path") {
        Some(toml::Value::String(path)) => path.clone(),
        Some(other) => return Err(format!("path must be a string, got {}", other.type_str())),
        None => return Err("a source table needs a path".into()),
    };
    // Not quoted: a database URL usually holds a password.
    if ["postgres://", "postgresql://", "mysql://"]
        .iter()
        .any(|s| path.starts_with(s))
    {
        return Err(
            "a database URL is not a path; use { type = \"postgres\" or \"mysql\", \
             connection = \"...\", table = \"...\" }"
                .into(),
        );
    }
    if crate::web::is_web(&path) {
        crate::web::validate(&path).map_err(|e| format!("the source {e}"))?;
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

fn sources<'de, D: Deserializer<'de>>(d: D) -> Result<Sources, D::Error> {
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

/// One `[metrics.<name>]`. `table` and `expression` are `Option` so a missing
/// key reaches `metrics::validate`, whose error names the metric.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metric {
    /// A source or model.
    pub table: Option<String>,
    /// An aggregate such as `SUM(amount)`, inserted into the query as written.
    pub expression: Option<String>,
    /// Columns `--by` may group by.
    #[serde(default)]
    pub dimensions: Vec<String>,
}

/// One `[unit_tests.<name>]`. `model` and `expect` are `Option` so a missing key
/// reaches `unit_tests::validate`, whose error names the test.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitTest {
    pub model: Option<String>,
    /// Table name -> rows (column -> value) the model reads.
    #[serde(default)]
    pub given: BTreeMap<String, Vec<BTreeMap<String, toml::Value>>>,
    pub expect: Option<Vec<BTreeMap<String, toml::Value>>>,
    /// Compare rows in sequence instead of as a multiset.
    #[serde(default)]
    pub ordered: bool,
}

/// A column check. Each compiles to a query that must return no rows.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Check {
    NotNull,
    Unique,
    /// Compared as text, so numeric columns take values like `["1", "2"]`.
    AcceptedValues(Vec<String>),
    /// Every non-NULL value must exist in `column` of the model or source `table`.
    Relationships {
        table: String,
        column: String,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Severity {
    #[default]
    Error,
    /// A failing check is reported but doesn't fail `pqflow test`.
    Warn,
}

/// table -> column -> checks.
pub type Tests = BTreeMap<String, BTreeMap<String, Vec<TestCheck>>>;

/// One entry of a column's check list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestCheck {
    pub check: Check,
    pub severity: Severity,
}

fn tests<'de, D: Deserializer<'de>>(d: D) -> Result<Tests, D::Error> {
    BTreeMap::<String, toml::Value>::deserialize(d)?
        .into_iter()
        .map(|(table, value)| {
            let toml::Value::Table(columns) = value else {
                return Err(D::Error::custom(format!(
                    "{table}: expected a table of columns, got {value}"
                )));
            };
            let columns = columns
                .into_iter()
                .map(|(column, value)| {
                    let toml::Value::Array(entries) = value else {
                        return Err(D::Error::custom(format!(
                            "{table}.{column}: expected a list of checks, got {value}"
                        )));
                    };
                    let parsed = entries
                        .into_iter()
                        .map(|v| parse_test_check(v).map_err(|e| format!("{table}.{column}: {e}")))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(D::Error::custom)?;
                    Ok((column, parsed))
                })
                .collect::<Result<_, D::Error>>()?;
            Ok((table, columns))
        })
        .collect()
}

fn parse_check(value: toml::Value) -> Result<Check, String> {
    let shown = value.to_string();
    value
        .try_into::<Check>()
        .map_err(|e| format!("invalid check {shown}: {}", e.message()))
}

fn parse_test_check(value: toml::Value) -> Result<TestCheck, String> {
    let mut table = match value {
        toml::Value::Table(t) if t.contains_key("check") || t.contains_key("severity") => t,
        other => {
            return Ok(TestCheck {
                check: parse_check(other)?,
                severity: Severity::Error,
            })
        }
    };
    let severity = match table.remove("severity") {
        None => Severity::Error,
        Some(toml::Value::String(s)) if s == "error" => Severity::Error,
        Some(toml::Value::String(s)) if s == "warn" => Severity::Warn,
        Some(other) => {
            return Err(format!(
                "unknown severity {other}; expected \"error\" or \"warn\""
            ))
        }
    };
    let Some(check) = table.remove("check") else {
        return Err("severity needs a `check`".to_string());
    };
    if let Some(key) = table.keys().next() {
        return Err(format!(
            "unknown key '{key}' next to `check` and `severity`"
        ));
    }
    Ok(TestCheck {
        check: parse_check(check)?,
        severity,
    })
}

#[derive(Debug, Default, Deserialize)]
pub struct Models {
    /// Pre-M2 configs listed the run order here; it is now inferred and ignored.
    #[serde(default)]
    pub order: Option<Vec<String>>,
    #[serde(flatten)]
    pub settings: BTreeMap<String, ModelSettings>,
}

/// Declares the struct of model settings and what must cover each of them, so a
/// new setting is one field: its name, reading it from a header, and merging it.
macro_rules! model_settings {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            $($(#[$attr:meta])* pub $field:ident: Option<$type:ty>,)*
        }
    ) => {
        $(#[$meta])*
        pub struct $name {
            $($(#[$attr])* pub $field: Option<$type>,)*
        }

        impl $name {
            /// The name of every setting.
            pub const NAMES: &'static [&'static str] = &[$(stringify!($field)),*];

            /// Set `key` from the text a header gives it; `false` if there is
            /// no such setting.
            pub(crate) fn set_from_header(&mut self, key: &str, text: &str) -> Result<bool> {
                match key {
                    $(stringify!($field) => {
                        if self.$field.is_some() {
                            bail!("{key} is set twice in the header");
                        }
                        self.$field = Some(HeaderValue::read(key, text)?);
                    })*
                    _ => return Ok(false),
                }
                Ok(true)
            }

            /// The settings of both, or the name of one that both set.
            pub(crate) fn merge(&self, other: &Self) -> Result<Self, &'static str> {
                Ok(Self {
                    $($field: match (&self.$field, &other.$field) {
                        (Some(_), Some(_)) => return Err(stringify!($field)),
                        (own, others) => own.as_ref().or(others.as_ref()).cloned(),
                    },)*
                })
            }
        }
    };
}

model_settings! {
    /// Settings for one model, from `[models.<name>]` or the model's
    /// `-- pqflow:` header.
    #[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ModelSettings {
        /// Write Hive-style `<col>=<value>/` directories instead of one file.
        #[serde(default)]
        pub partition_by: Option<Vec<String>>,
        /// `table` (default) rebuilds every run; `incremental` appends new rows;
        /// `view` writes nothing and is computed on read.
        #[serde(default)]
        pub materialized: Option<Materialized>,
        /// Watermark column for incremental models.
        #[serde(default)]
        pub updated_at: Option<String>,
        /// `"N days"`: rebuild the newest N days of date partitions on every run.
        #[serde(default)]
        pub lookback: Option<String>,
        /// Age tiers for the date partitions of an incremental model: how often
        /// each is rebuilt, and when it freezes.
        #[serde(default)]
        pub refresh: Option<Vec<RefreshTier>>,
        /// Most rows in one Parquet file of a directory output.
        #[serde(default, deserialize_with = "positive_rows")]
        pub target_rows_per_file: Option<usize>,
        /// What an incremental append does when its SELECT adds columns.
        #[serde(default)]
        pub on_schema_change: Option<OnSchemaChange>,
        /// Memory limit for this model's own pool; validated in `settings`.
        #[serde(default)]
        pub memory_limit: Option<RawLimit>,
        /// Replaced outputs to keep under `.snapshots/`; 0 keeps none.
        #[serde(default, deserialize_with = "snapshot_count")]
        pub keep_snapshots: Option<u32>,
        /// Parquet codec such as `zstd(6)`; validated in `settings`.
        #[serde(default)]
        pub compression: Option<String>,
        /// Most rows in one Parquet row group; validated in `settings`.
        #[serde(default)]
        pub max_row_group_size: Option<RawRows>,
        /// Columns that get a bloom filter; validated in `settings`.
        #[serde(default)]
        pub bloom_filter_columns: Option<Vec<String>>,
        /// `none`, `chunk` or `page`; validated in `settings`.
        #[serde(default)]
        pub statistics: Option<String>,
        /// Columns to sort every write by, each with an optional `ASC` / `DESC`;
        /// validated in `settings`.
        #[serde(default)]
        pub sort_by: Option<Vec<String>>,
        /// Columns that identify a row of an incremental model, so a run merges
        /// changed rows into the output; validated in `settings`.
        #[serde(default)]
        pub unique_key: Option<Vec<String>>,
        /// Most rows in one Parquet data page; validated in `settings`.
        #[serde(default)]
        pub max_page_rows: Option<RawRows>,
        /// `"1.0"` or `"2.0"`; validated in `settings`.
        #[serde(default)]
        pub writer_version: Option<RawText>,
        /// Column to Parquet encoding; validated in `settings`.
        #[serde(default)]
        pub encodings: Option<BTreeMap<String, RawText>>,
        /// Always or never use the cluster, whatever the model reads.
        #[serde(default)]
        pub cluster: Option<ClusterRule>,
        /// The database table a run copies the output into, or what is wrong with
        /// the setting; `settings` adds the model's name.
        #[serde(default, deserialize_with = "publish")]
        pub publish: Option<Result<Publish, String>>,
    }
}

fn publish<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Result<Publish, String>>, D::Error> {
    // Through `Value`: serde's own error would quote a connection given alone.
    let value = toml::Value::deserialize(d)?;
    Ok(Some(Publish::parse(&value)))
}

/// One `refresh` tier as written: partitions up to `within` days old are
/// rebuilt `every` `"run"` or `"N days"`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshTier {
    pub within: String,
    pub every: String,
}

/// A whole number above zero. Serde's own error would not name the setting.
fn positive_rows<'de, D: Deserializer<'de>>(d: D) -> Result<Option<usize>, D::Error> {
    let invalid = |got: &dyn std::fmt::Display| {
        D::Error::custom(format!(
            "target_rows_per_file must be a positive whole number, got {got}"
        ))
    };
    Option::<i64>::deserialize(d)
        .map_err(|e| invalid(&e))?
        .map(|n| {
            usize::try_from(n)
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid(&n))
        })
        .transpose()
}

/// A whole number of zero or more. Serde's own error would not name the setting.
fn snapshot_count<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    let invalid = |got: &dyn std::fmt::Display| {
        D::Error::custom(format!(
            "keep_snapshots must be a whole number of 0 or more, got {got}"
        ))
    };
    Option::<i64>::deserialize(d)
        .map_err(|e| invalid(&e))?
        .map(|n| u32::try_from(n).map_err(|_| invalid(&n)))
        .transpose()
}

fn default_keep_snapshots<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    Ok(snapshot_count(d)?.unwrap_or(0))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Materialized {
    Table,
    Incremental,
    View,
}

/// How an incremental append treats columns that are not in the output yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaChange {
    /// An added column fails the append.
    #[default]
    Fail,
    /// An added column is written; older rows read it as NULL.
    AppendNewColumns,
}

fn default_output_dir() -> String {
    "target/pqflow".into()
}

impl Config {
    pub fn load(project: &Path) -> Result<Self> {
        Self::load_with(project, |name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(VarError::NotPresent) => Ok(None),
            Err(e) => Err(e),
        })
    }

    /// `load` with the variable lookup injected. `${NAME}` and `${NAME:-default}`
    /// are expanded in `output_dir`, the source paths, `[cluster].scheduler` and the `memory_limit`s,
    /// after parsing, so a value can't change the TOML around it.
    pub fn load_with(
        project: &Path,
        lookup: impl Fn(&str) -> Result<Option<String>, VarError>,
    ) -> Result<Self> {
        let path = project.join("pqflow.toml");
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        let mut table: toml::Table =
            parse_toml(&text).with_context(|| format!("parsing {}", path.display()))?;
        warn_written_passwords(&table);
        expand_table(&mut table, &lookup).with_context(|| format!("parsing {}", path.display()))?;
        // Through text, not `Value::try_into`, which would turn a TOML date in
        // `[vars]` into a string and hide the error `vars` reports for it.
        // The text is regenerated, so its line numbers mean nothing: keep the message only.
        let expanded =
            toml::to_string(&table).with_context(|| format!("parsing {}", path.display()))?;
        let cfg: Self = toml::from_str(&expanded)
            .map_err(|e| anyhow::anyhow!("{}", e.message()))
            .with_context(|| format!("parsing {}", path.display()))?;
        crate::web::refuse_output_dir(&cfg.output_dir)
            .map_err(anyhow::Error::msg)
            .with_context(|| format!("parsing {}", path.display()))?;
        if cfg.has_legacy_order() {
            eprintln!(
                "warning: {}: [models].order is ignored; run order is now inferred from each \
                 model's SQL. Remove it to silence this warning.",
                path.display()
            );
        }
        Ok(cfg)
    }

    pub fn has_legacy_order(&self) -> bool {
        self.models.order.is_some()
    }

    pub fn source_names(&self) -> BTreeSet<String> {
        self.sources.keys().cloned().collect()
    }
}

/// Parses pqflow.toml. The error leaves out the line it is about when that line
/// may hold a database password.
fn parse_toml(text: &str) -> Result<toml::Table> {
    toml::from_str(text).map_err(|e: toml::de::Error| {
        let at = e.span().map_or(0, |span| span.start.min(text.len()));
        let start = text[..at].rfind('\n').map_or(0, |i| i + 1);
        let line = text[start..].lines().next().unwrap_or_default();
        if line.contains("://") {
            let number = text[..start].lines().count() + 1;
            return anyhow::anyhow!("line {number} is not valid TOML");
        }
        e.into()
    })
}

fn warn_written_passwords(table: &toml::Table) {
    let sources = table.get("sources").and_then(toml::Value::as_table);
    for (name, source) in sources.into_iter().flatten() {
        let connection = source.get("connection").and_then(toml::Value::as_str);
        if connection.is_some_and(has_written_password) {
            eprintln!(
                "warning: source '{name}': the connection has a password written in pqflow.toml; \
                 put it in an environment variable and write ${{NAME}} instead"
            );
        }
    }
    let Some(toml::Value::Table(models)) = table.get("models") else {
        return;
    };
    for (name, model) in models {
        let connection = model
            .get("publish")
            .and_then(|p| p.get("connection"))
            .and_then(toml::Value::as_str);
        if connection.is_some_and(has_written_password) {
            eprintln!(
                "warning: model '{name}': the publish connection has a password written in \
                 pqflow.toml; put it in an environment variable and write ${{NAME}} instead"
            );
        }
    }
}

/// Whether `expand` accepts every `${` in `text`, apart from unset variables.
fn is_expandable(text: &str) -> bool {
    expand("", text, |_| Ok(Some(String::new()))).is_ok()
}

/// Expands `value` if it is a string; `label` names it in errors.
fn expand_value(
    value: &mut toml::Value,
    label: &str,
    must_not_be_empty: bool,
    lookup: &impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<()> {
    if let toml::Value::String(text) = value {
        let expanded = expand(label, text, lookup)?;
        if must_not_be_empty && expanded.is_empty() {
            bail!("{label} is empty after expanding variables");
        }
        *text = expanded;
    }
    Ok(())
}

fn expand_connection(
    connection: &mut toml::Value,
    label: &str,
    lookup: &impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<()> {
    // `expand` quotes the text around a malformed `${`, and that text may be a
    // password.
    if connection.as_str().is_some_and(|text| !is_expandable(text)) {
        bail!("{label} has a ${{ that is not a ${{NAME}} or ${{NAME:-default}}");
    }
    expand_value(connection, label, true, lookup)
}

fn expand_table(
    table: &mut toml::Table,
    lookup: &impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<()> {
    if let Some(value) = table.get_mut("output_dir") {
        expand_value(value, "output_dir", true, lookup)?;
    }
    if let Some(value) = table.get_mut("memory_limit") {
        expand_value(value, "memory_limit", false, lookup)?;
    }
    if let Some(scheduler) = table
        .get_mut("cluster")
        .and_then(|c| c.as_table_mut())
        .and_then(|c| c.get_mut("scheduler"))
    {
        expand_value(scheduler, "[cluster] scheduler", true, lookup)?;
    }
    if let Some(toml::Value::Table(sources)) = table.get_mut("sources") {
        for (name, value) in sources.iter_mut() {
            let label = format!("source '{name}' path");
            match value {
                toml::Value::Table(source) => {
                    if let Some(path) = source.get_mut("path") {
                        expand_value(path, &label, true, lookup)?;
                    }
                    if let Some(url) = source.get_mut("url") {
                        let label = format!("source '{name}' url");
                        expand_value(url, &label, true, lookup)?;
                    }
                    if let Some(connection) = source.get_mut("connection") {
                        let label = format!("source '{name}' connection");
                        expand_connection(connection, &label, lookup)?;
                    }
                }
                other => expand_value(other, &label, true, lookup)?,
            }
        }
    }
    if let Some(toml::Value::Table(models)) = table.get_mut("models") {
        for (name, value) in models.iter_mut() {
            if let Some(limit) = value.as_table_mut().and_then(|m| m.get_mut("memory_limit")) {
                let label = format!("model '{name}' memory_limit");
                expand_value(limit, &label, false, lookup)?;
            }
            let publish = value.as_table_mut().and_then(|m| m.get_mut("publish"));
            if let Some(connection) = publish
                .and_then(toml::Value::as_table_mut)
                .and_then(|p| p.get_mut("connection"))
            {
                let label = format!("model '{name}' publish connection");
                expand_connection(connection, &label, lookup)?;
            }
        }
    }
    Ok(())
}
