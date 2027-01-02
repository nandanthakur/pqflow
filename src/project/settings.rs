//! What a model's settings mean: the rules between them, and the values the rest
//! of the code uses.
//!
//! Everything is checked when the project is loaded, and every error names the model,
//! or `pqflow.toml`. The rules that involve several settings: a view can't set what
//! only matters for a written output; `lookback`, `refresh` and `unique_key` need an
//! incremental model and exclude each other; `refresh` needs one partition column and
//! tiers of rising age. A partition column's name must read back from a path. Parquet
//! settings start from the session's options and change only what is set.

pub use crate::project::config::{header_keys, parse_header};
pub(crate) use crate::project::config::{header_lines, without_tags};

use crate::project::config::{
    bad_memory_limit, ClusterRule, Config, Materialized, MemoryLimit, ModelSettings, OnVarsChange,
    RawLimit, RawRows, RawText, Replace,
};
use crate::util::sql::quote_ident;
use anyhow::{bail, Context, Result};
use datafusion::common::config::TableParquetOptions;
use datafusion::common::parquet_config::{
    DFParquetCompression, DFParquetStatistics, DFParquetWriterVersion,
};
use datafusion::logical_expr::SortExpr;
use datafusion::prelude::ident;
use object_store::path::PathPart;
use std::collections::{BTreeMap, BTreeSet};

/// One `sort_by` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    pub column: String,
    pub descending: bool,
}

impl SortKey {
    pub fn direction(&self) -> &'static str {
        if self.descending {
            "DESC"
        } else {
            "ASC"
        }
    }

    /// `"col" ASC NULLS LAST` or `"col" DESC NULLS FIRST`: NULLs sort as the
    /// largest value, as in DataFusion's `ORDER BY`.
    pub fn sql_order(&self) -> String {
        let nulls = if self.descending { "FIRST" } else { "LAST" };
        format!(
            "{} {} NULLS {nulls}",
            quote_ident(&self.column),
            self.direction()
        )
    }

    /// The same order as a sort expression.
    pub fn sort_expr(&self) -> SortExpr {
        ident(&self.column).sort(!self.descending, self.descending)
    }
}

/// The columns that `keep_history` adds to a model's output: see `project/history`.
pub(crate) const VALID_FROM: &str = "valid_from";
/// NULL in the current version of a row.
pub(crate) const VALID_TO: &str = "valid_to";

/// How a model's output is built.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Materialization {
    /// Rebuilt from scratch every run.
    #[default]
    Table,
    /// Appends rows whose `updated_at` is newer than the output's maximum.
    Incremental { updated_at: String },
    /// Registered as a DataFusion view; nothing is written.
    View,
}

/// Combine a model's header and `[models.<name>]` settings. A setting given
/// in both places is an error, so neither silently wins.
pub fn merge(name: &str, header: &ModelSettings, config: &ModelSettings) -> Result<ModelSettings> {
    header.merge(config).map_err(|field| {
        anyhow::anyhow!(
            "model '{name}' sets {field} in both its header and [models.{name}]; keep one"
        )
    })
}

pub fn materialization(name: &str, settings: &ModelSettings) -> Result<Materialization> {
    match (settings.materialized, &settings.updated_at) {
        (Some(Materialized::View), _) if settings.partition_by.is_some() => {
            bail!("model '{name}' is a view and cannot set partition_by")
        }
        (Some(Materialized::Incremental), Some(col)) => Ok(Materialization::Incremental {
            updated_at: col.clone(),
        }),
        (Some(Materialized::Incremental), None) => {
            bail!("model '{name}' is incremental but sets no updated_at column")
        }
        (_, Some(_)) => {
            bail!("model '{name}' sets updated_at but is not materialized = incremental")
        }
        (Some(Materialized::View), None) => Ok(Materialization::View),
        (_, None) => Ok(Materialization::Table),
    }
}

/// The model's `partition_by` columns. A name is refused when it would not read back
/// from its directories: DataFusion escapes some characters in `<column>=<value>` when
/// it writes and unescapes only the value when it reads, and it ends the name at the
/// first `=`. It skips a directory of any other column, so every row would be missing.
pub fn partition_by(name: &str, settings: &ModelSettings) -> Result<Vec<String>> {
    let columns = settings.partition_by.clone().unwrap_or_default();
    for column in &columns {
        if let Some(c) = column.chars().find(|c| *c == '=' || is_escaped(*c)) {
            bail!(
                "model '{name}' has partition_by '{column}', but a partition column's name can't \
                 contain {c:?}: it becomes a directory name, which would not read back; rename \
                 the column in the model's SQL"
            );
        }
    }
    Ok(columns)
}

/// Whether `c` is escaped in the name of a partition directory.
fn is_escaped(c: char) -> bool {
    // With the `=` that follows a name, so that `.` is not taken for a path of its own.
    let text = format!("{c}=");
    PathPart::from(text.as_str()).as_ref() != text
}

/// `3 days` or `1 day`: a whole number of days above zero that fits an `i32`
/// day number.
fn whole_days(text: &str) -> Option<u32> {
    let mut words = text.split_whitespace();
    let (Some(n), Some(unit), None) = (words.next(), words.next(), words.next()) else {
        return None;
    };
    if !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let days: u32 = n.parse().ok()?;
    let unit_ok = unit == "days" || (unit == "day" && days == 1);
    (days != 0 && i32::try_from(days).is_ok() && unit_ok).then_some(days)
}

/// The window of a `lookback = "N days"` setting, in days.
pub fn lookback_days(name: &str, settings: &ModelSettings) -> Result<Option<u32>> {
    let Some(text) = &settings.lookback else {
        return Ok(None);
    };
    if settings.materialized != Some(Materialized::Incremental) {
        bail!("model '{name}' sets lookback but is not materialized = incremental");
    }
    whole_days(text).map(Some).with_context(|| {
        format!(
            "model '{name}' has lookback '{text}'; expected a whole number of days like \"3 days\""
        )
    })
}

/// The model's own `memory_limit`, if it sets one.
pub fn memory_limit(name: &str, settings: &ModelSettings) -> Result<Option<MemoryLimit>> {
    let Some(raw) = &settings.memory_limit else {
        return Ok(None);
    };
    let limit = match raw {
        RawLimit::Text(text) => MemoryLimit::parse(text).ok_or_else(|| text.clone()),
        RawLimit::Other(got) => Err(got.clone()),
    }
    .map_err(|got| anyhow::anyhow!("model '{name}': {}", bad_memory_limit(&got)))?;
    if settings.materialized == Some(Materialized::View) {
        bail!("model '{name}' is a view and cannot set memory_limit");
    }
    Ok(Some(limit))
}

/// The model's own `cluster` rule. A view is computed by the models that read it.
pub fn cluster(name: &str, settings: &ModelSettings) -> Result<Option<ClusterRule>> {
    if settings.cluster.is_some() && settings.materialized == Some(Materialized::View) {
        bail!("model '{name}' is a view and cannot set cluster");
    }
    Ok(settings.cluster)
}

/// The model's own `keep_snapshots`, if it sets one. A view has nothing to snapshot.
pub fn keep_snapshots(name: &str, settings: &ModelSettings) -> Result<Option<u32>> {
    if settings.keep_snapshots.is_some() && settings.materialized == Some(Materialized::View) {
        bail!("model '{name}' is a view and cannot set keep_snapshots");
    }
    Ok(settings.keep_snapshots)
}

/// The model's `sort_by` keys, in the order written. A view writes nothing to sort.
pub fn sort_by(name: &str, settings: &ModelSettings) -> Result<Vec<SortKey>> {
    let Some(entries) = &settings.sort_by else {
        return Ok(Vec::new());
    };
    if settings.materialized == Some(Materialized::View) {
        bail!("model '{name}' is a view and cannot set sort_by");
    }
    if entries.is_empty() {
        bail!("model '{name}' sets sort_by with no columns");
    }
    entries
        .iter()
        .map(|entry| {
            let entry = entry.trim();
            let mut words: Vec<&str> = entry.split_whitespace().collect();
            let mut descending = false;
            if let (Some(last), true) = (words.last().copied(), words.len() > 1) {
                if last.eq_ignore_ascii_case("DESC") {
                    descending = true;
                } else if !last.eq_ignore_ascii_case("ASC") {
                    bail!(
                        "model '{name}' has sort_by '{entry}' with unknown direction '{last}'; \
                         expected ASC or DESC"
                    );
                }
                words.pop();
            } else if let Some(only) = words.first() {
                // A lone direction word has no column.
                if only.eq_ignore_ascii_case("DESC") || only.eq_ignore_ascii_case("ASC") {
                    words.clear();
                }
            }
            match words.as_slice() {
                [column] => Ok(SortKey {
                    column: column.to_string(),
                    descending,
                }),
                [] => bail!("model '{name}' has an empty sort_by entry"),
                _ => bail!(
                    "model '{name}' has sort_by '{entry}'; expected one column and an optional \
                     ASC or DESC"
                ),
            }
        })
        .collect()
}

/// The columns that identify a row of an incremental model, empty when the
/// model appends.
pub fn unique_key(name: &str, settings: &ModelSettings) -> Result<Vec<String>> {
    let Some(columns) = &settings.unique_key else {
        return Ok(Vec::new());
    };
    if settings.materialized != Some(Materialized::Incremental) {
        bail!("model '{name}' sets unique_key but is not materialized = incremental");
    }
    if settings.lookback.is_some() {
        bail!("model '{name}' sets both lookback and unique_key; they cannot be combined");
    }
    if settings.refresh.is_some() {
        bail!("model '{name}' sets both refresh and unique_key; they cannot be combined");
    }
    if columns.is_empty() {
        bail!("model '{name}' sets unique_key with no columns");
    }
    Ok(columns.clone())
}

/// Which rows a merge by `unique_key` drops from the output.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Deletes {
    /// Those whose key the SELECT doesn't have any more.
    pub missing: bool,
    /// Those whose newest version meets this SQL condition.
    pub when: Option<String>,
}

impl Deletes {
    pub fn any(&self) -> bool {
        self.missing || self.when.is_some()
    }
}

pub fn deletes(name: &str, settings: &ModelSettings) -> Result<Deletes> {
    let set = [
        ("delete_missing", settings.delete_missing.is_some()),
        ("delete_when", settings.delete_when.is_some()),
    ];
    if let (Some((key, _)), None) = (set.iter().find(|(_, is_set)| *is_set), &settings.unique_key) {
        bail!("model '{name}' sets {key} but no unique_key, which says what row is meant");
    }
    let when = settings.delete_when.clone();
    check_condition(name, "delete_when", when.as_deref())?;
    Ok(Deletes {
        missing: settings.delete_missing.unwrap_or_default(),
        when,
    })
}

fn check_condition(name: &str, key: &str, when: Option<&str>) -> Result<()> {
    if when.is_some_and(|when| when.trim().is_empty()) {
        bail!("model '{name}' sets {key} with no condition");
    }
    Ok(())
}

/// The SQL condition of a row whose key a merge by `unique_key` erases.
pub fn erase_when(name: &str, settings: &ModelSettings) -> Result<Option<String>> {
    if settings.erase_when.is_some() && settings.unique_key.is_none() {
        bail!("model '{name}' sets erase_when but no unique_key, which says what row is meant");
    }
    check_condition(name, "erase_when", settings.erase_when.as_deref())?;
    Ok(settings.erase_when.clone())
}

/// Whether a merge by `unique_key` keeps the versions that it replaces (`project/history`).
pub fn keep_history(name: &str, settings: &ModelSettings) -> Result<bool> {
    if settings.keep_history.is_some() && settings.unique_key.is_none() {
        bail!("model '{name}' sets keep_history but no unique_key, which says what row is meant");
    }
    Ok(settings.keep_history.unwrap_or_default())
}

/// What a new value of a variable does. Only an incremental model has rows to keep, and one
/// with `refresh` keeps them anyway.
pub fn on_vars_change(name: &str, settings: &ModelSettings) -> Result<OnVarsChange> {
    let Some(does) = settings.on_vars_change else {
        return Ok(OnVarsChange::default());
    };
    if settings.materialized != Some(Materialized::Incremental) {
        bail!("model '{name}' sets on_vars_change but is not materialized = incremental");
    }
    if settings.refresh.is_some() {
        bail!(
            "model '{name}' sets on_vars_change and refresh, whose tiers say which partitions \
             get a new value"
        );
    }
    Ok(does)
}

/// Whether an incremental model may start again from what its source has.
pub fn full_refresh(name: &str, settings: &ModelSettings) -> Result<bool> {
    let is_incremental = settings.materialized == Some(Materialized::Incremental);
    if settings.full_refresh.is_some() && !is_incremental {
        bail!(
            "model '{name}' sets full_refresh but is not materialized = incremental, so every \
             build makes it again from its source"
        );
    }
    Ok(settings.full_refresh.unwrap_or(true))
}

/// When `run --test` replaces the output. A model that adds to its output or changes only some
/// partitions has no new output that could be tested on its own.
pub fn replace(name: &str, settings: &ModelSettings) -> Result<Replace> {
    let replace = settings.replace.unwrap_or_default();
    let is_whole = match settings.materialized.unwrap_or(Materialized::Table) {
        Materialized::Table => true,
        Materialized::Incremental => settings.unique_key.is_some(),
        Materialized::View => false,
    };
    if replace == Replace::AfterTests && !is_whole {
        bail!(
            "model '{name}' sets replace = \"after_tests\", which needs a model that writes its \
             whole output: a table, or an incremental model with a unique_key"
        );
    }
    Ok(replace)
}

/// How far before the watermark a merge by `unique_key` reads again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Late {
    Days(u32),
    /// For an `updated_at` that is a whole number.
    Number(u64),
}

pub fn late(name: &str, settings: &ModelSettings) -> Result<Option<Late>> {
    let Some(RawText::Text(text) | RawText::Other(text)) = &settings.late else {
        return Ok(None);
    };
    if settings.unique_key.is_none() {
        bail!("model '{name}' sets late but no unique_key, which says what row is meant");
    }
    let number = || text.parse().ok().filter(|n| *n > 0).map(Late::Number);
    let late = whole_days(text).map(Late::Days).or_else(number);
    late.map(Some).with_context(|| {
        format!(
            "model '{name}' has late '{text}'; expected a whole number of days like \"7 days\", or \
             a number like 1000 for an updated_at that is a whole number"
        )
    })
}

/// The model's `tags`. A `+` or a space would make `--select tag:<tag>` hard to write.
pub fn tags(name: &str, settings: &ModelSettings) -> Result<BTreeSet<String>> {
    let Some(tags) = &settings.tags else {
        return Ok(BTreeSet::new());
    };
    if tags.is_empty() {
        bail!("model '{name}' sets tags with no tag");
    }
    let allowed = |c: char| c.is_alphanumeric() || matches!(c, '_' | '-' | '.');
    if let Some(tag) = tags
        .iter()
        .find(|t| t.is_empty() || !t.chars().all(allowed))
    {
        bail!("model '{name}': the tag '{tag}' may have only letters, digits, '_', '-' and '.'");
    }
    Ok(tags.iter().cloned().collect())
}

/// A Parquet encoding a column can be given in `encodings`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Encoding {
    Plain,
    Dictionary,
    DeltaBinaryPacked,
    DeltaLengthByteArray,
    DeltaByteArray,
    ByteStreamSplit,
}

impl Encoding {
    pub const NAMES: &'static str = "plain, dictionary, delta_binary_packed, \
         delta_length_byte_array, delta_byte_array or byte_stream_split";

    fn parse(who: &str, name: &str) -> Result<Self> {
        Ok(match name {
            "plain" => Self::Plain,
            "dictionary" => Self::Dictionary,
            "delta_binary_packed" => Self::DeltaBinaryPacked,
            "delta_length_byte_array" => Self::DeltaLengthByteArray,
            "delta_byte_array" => Self::DeltaByteArray,
            "byte_stream_split" => Self::ByteStreamSplit,
            "alp" => bail!(
                "{who}: encoding alp is not supported: it is still in preview in the Parquet \
                 spec and many readers can't read it"
            ),
            other => bail!(
                "{who}: unknown encoding '{other}'; expected {}",
                Self::NAMES
            ),
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Plain => "plain",
            Self::Dictionary => "dictionary",
            Self::DeltaBinaryPacked => "delta_binary_packed",
            Self::DeltaLengthByteArray => "delta_length_byte_array",
            Self::DeltaByteArray => "delta_byte_array",
            Self::ByteStreamSplit => "byte_stream_split",
        }
    }
}

/// Parquet write settings, as parsed from a model or from `pqflow.toml`. A
/// `None` field leaves DataFusion's session value in place.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParquetWrite {
    pub compression: Option<DFParquetCompression>,
    /// Most rows in one row group.
    pub max_row_group_size: Option<usize>,
    /// Sorted, without duplicates.
    pub bloom_filter_columns: Option<Vec<String>>,
    pub statistics: Option<DFParquetStatistics>,
    /// Most rows in one data page.
    pub max_page_rows: Option<usize>,
    pub writer_version: Option<DFParquetWriterVersion>,
    /// Column to encoding; a model's own, never inherited.
    pub encodings: Option<BTreeMap<String, Encoding>>,
}

impl ParquetWrite {
    /// Validate the settings as written; `who` (`model 'x'` or `pqflow.toml`)
    /// names the owner in errors.
    fn parse(who: &str, settings: &ModelSettings) -> Result<Self> {
        let bloom_filter_columns = settings
            .bloom_filter_columns
            .as_deref()
            .map(|columns| {
                if columns.is_empty() {
                    bail!("{who} sets bloom_filter_columns with no columns");
                }
                let mut sorted = columns.to_vec();
                sorted.sort();
                sorted.dedup();
                Ok(sorted)
            })
            .transpose()?;
        let positive = |setting: &str, raw: Option<&RawRows>| {
            raw.map(|raw| match raw {
                RawRows::Whole(n) if *n > 0 => Ok(*n as usize),
                RawRows::Whole(n) => {
                    bail!("{who}: {setting} must be a positive whole number, got {n}")
                }
                RawRows::Other(got) => {
                    bail!("{who}: {setting} must be a positive whole number, got {got}")
                }
            })
            .transpose()
        };
        let writer_version = settings
            .writer_version
            .as_ref()
            .map(|raw| match raw {
                RawText::Text(text) if matches!(text.as_str(), "1.0" | "2.0") => text
                    .parse()
                    .map_err(|e| anyhow::anyhow!("{who}: writer_version: {e}")),
                RawText::Text(got) | RawText::Other(got) => {
                    bail!("{who}: writer_version must be \"1.0\" or \"2.0\", got {got}")
                }
            })
            .transpose()?;
        let encodings = settings
            .encodings
            .as_ref()
            .map(|columns| {
                if columns.is_empty() {
                    bail!("{who} sets encodings with no columns");
                }
                columns
                    .iter()
                    .map(|(column, raw)| match raw {
                        RawText::Text(name) => Ok((column.clone(), Encoding::parse(who, name)?)),
                        RawText::Other(got) => bail!(
                            "{who}: encoding for '{column}' must be a string such as \
                             \"plain\", got {got}"
                        ),
                    })
                    .collect::<Result<BTreeMap<_, _>>>()
            })
            .transpose()?;
        Ok(Self {
            compression: settings
                .compression
                .as_deref()
                .map(|c| {
                    c.parse()
                        .map_err(|e| anyhow::anyhow!("{who}: compression: {e}"))
                })
                .transpose()?,
            max_row_group_size: positive(
                "max_row_group_size",
                settings.max_row_group_size.as_ref(),
            )?,
            bloom_filter_columns,
            statistics: settings
                .statistics
                .as_deref()
                .map(|s| {
                    s.parse()
                        .map_err(|e| anyhow::anyhow!("{who}: statistics: {e}"))
                })
                .transpose()?,
            max_page_rows: positive("max_page_rows", settings.max_page_rows.as_ref())?,
            writer_version,
            encodings,
        })
    }

    /// The model's own settings. A view writes nothing, so it can't set any.
    pub fn of_model(name: &str, settings: &ModelSettings) -> Result<Self> {
        let own = Self::parse(&format!("model '{name}'"), settings)?;
        if own != Self::default() && settings.materialized == Some(Materialized::View) {
            bail!("model '{name}' is a view and cannot set Parquet write options");
        }
        Ok(own)
    }

    /// The top-level settings of pqflow.toml. `encodings` belongs to a model.
    pub fn of_config(cfg: &Config) -> Result<Self> {
        if cfg.encodings.is_some() {
            bail!("pqflow.toml sets encodings, which only a model can set");
        }
        Self::parse(
            "pqflow.toml",
            &ModelSettings {
                compression: cfg.compression.clone(),
                max_row_group_size: cfg.max_row_group_size.clone(),
                bloom_filter_columns: cfg.bloom_filter_columns.clone(),
                statistics: cfg.statistics.clone(),
                max_page_rows: cfg.max_page_rows.clone(),
                writer_version: cfg.writer_version.clone(),
                ..ModelSettings::default()
            },
        )
    }

    /// Fields this one leaves unset, taken from `defaults`. `encodings` is
    /// never inherited.
    pub fn or(&self, defaults: &Self) -> Self {
        Self {
            compression: self.compression.or(defaults.compression),
            max_row_group_size: self.max_row_group_size.or(defaults.max_row_group_size),
            bloom_filter_columns: self
                .bloom_filter_columns
                .clone()
                .or_else(|| defaults.bloom_filter_columns.clone()),
            statistics: self.statistics.or(defaults.statistics),
            max_page_rows: self.max_page_rows.or(defaults.max_page_rows),
            writer_version: self.writer_version.or(defaults.writer_version),
            encodings: self.encodings.clone(),
        }
    }

    /// `TableParquetOptions` for a write: the session's own, with only the
    /// fields set here changed.
    pub fn options(&self, session: &TableParquetOptions) -> TableParquetOptions {
        let mut options = session.clone();
        if let Some(c) = self.compression {
            options.global.compression = Some(c);
        }
        if let Some(n) = self.max_row_group_size {
            options.global.max_row_group_size = n;
        }
        if let Some(s) = self.statistics {
            options.global.statistics_enabled = Some(s);
        }
        if let Some(n) = self.max_page_rows {
            options.global.data_page_row_count_limit = n;
        }
        if let Some(v) = self.writer_version {
            options.global.writer_version = v;
        }
        for column in self.bloom_filter_columns.iter().flatten() {
            options
                .column_specific_options
                .entry(column.clone())
                .or_default()
                .bloom_filter_enabled = Some(true);
        }
        for (column, encoding) in self.encodings.iter().flatten() {
            let entry = options
                .column_specific_options
                .entry(column.clone())
                .or_default();
            // A named encoding replaces the dictionary for the column.
            entry.dictionary_enabled = Some(*encoding == Encoding::Dictionary);
            if *encoding != Encoding::Dictionary {
                entry.encoding = Some(encoding.name().to_string());
            }
        }
        options
    }
}

/// How often a refresh tier's partitions are rebuilt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Every {
    /// On every run.
    Run,
    /// When their last refresh is at least this many days old.
    Days(u32),
}

/// Partitions up to `within_days` older than the newest partition are
/// rebuilt `every`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier {
    pub within_days: u32,
    pub every: Every,
}

/// The tiers of a `refresh` setting, in the order written.
pub fn refresh_tiers(name: &str, settings: &ModelSettings) -> Result<Option<Vec<Tier>>> {
    let Some(tiers) = &settings.refresh else {
        return Ok(None);
    };
    if settings.lookback.is_some() {
        bail!("model '{name}' sets both lookback and refresh; they cannot be combined");
    }
    if settings.materialized != Some(Materialized::Incremental) {
        bail!("model '{name}' sets refresh but is not materialized = incremental");
    }
    let columns = settings.partition_by.as_ref().map_or(0, Vec::len);
    if columns != 1 {
        bail!(
            "model '{name}' sets refresh, which needs exactly one partition_by column, got {columns}"
        );
    }
    if tiers.is_empty() {
        bail!("model '{name}' sets refresh with no tiers");
    }
    let mut resolved: Vec<Tier> = Vec::new();
    for tier in tiers {
        let within_days = whole_days(&tier.within).with_context(|| {
            format!(
                "model '{name}' has refresh within '{}'; expected a whole number of days like \
                 \"3 days\"",
                tier.within
            )
        })?;
        let every = match tier.every.as_str() {
            "run" => Every::Run,
            text => Every::Days(whole_days(text).with_context(|| {
                format!(
                    "model '{name}' has refresh every '{text}'; expected \"run\" or a whole \
                     number of days like \"7 days\""
                )
            })?),
        };
        if resolved
            .last()
            .is_some_and(|t| t.within_days >= within_days)
        {
            bail!(
                "model '{name}' has refresh within '{}' after a tier of {} days; within values \
                 must be strictly ascending",
                tier.within,
                resolved.last().map_or(0, |t| t.within_days)
            );
        }
        resolved.push(Tier { within_days, every });
    }
    Ok(Some(resolved))
}
