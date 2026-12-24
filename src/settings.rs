//! Per-model settings from a `-- pqflow: key=value` header in the model file.

use crate::config::{
    bad_memory_limit, ClusterRule, Config, Materialized, MemoryLimit, ModelSettings,
    OnSchemaChange, RawLimit, RawRows, RawText, RefreshTier,
};
use crate::dag::SortKey;
use crate::publish::Publish;
use anyhow::{bail, Context, Result};
use datafusion::common::config::TableParquetOptions;
use datafusion::common::parquet_config::{
    DFParquetCompression, DFParquetStatistics, DFParquetWriterVersion,
};
use serde::Deserialize;
use std::collections::BTreeMap;

const PREFIX: &str = "pqflow:";

/// Every key the `-- pqflow:` header accepts, in the order `parse_header`
/// matches them. Each `match` arm there needs an entry here; the
/// `unknown setting` error is built from this list.
pub const HEADER_KEYS: &[&str] = &[
    "partition_by",
    "materialized",
    "updated_at",
    "lookback",
    "refresh",
    "target_rows_per_file",
    "on_schema_change",
    "memory_limit",
    "keep_snapshots",
    "compression",
    "max_row_group_size",
    "bloom_filter_columns",
    "statistics",
    "sort_by",
    "unique_key",
    "max_page_rows",
    "writer_version",
    "encodings",
    "cluster",
];

/// `a, b, c or d`: the header keys as the `unknown setting` error lists them.
fn expected_keys() -> String {
    match HEADER_KEYS.split_last() {
        Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
        None => String::new(),
    }
}

/// The `key` and `value` of each `-- pqflow:` line in the comment block at the
/// top of a SQL file, which ends at the first line that is not blank or a `--`
/// comment.
pub(crate) fn header_lines(sql: &str) -> impl Iterator<Item = Result<(&str, &str)>> {
    sql.lines()
        .map(str::trim)
        .take_while(|line| line.is_empty() || line.starts_with("--"))
        .filter_map(|line| {
            let setting = line.strip_prefix("--")?.trim().strip_prefix(PREFIX)?;
            Some(
                setting
                    .split_once('=')
                    .map(|(key, value)| (key.trim(), value.trim()))
                    .with_context(|| format!("header line '{line}' is not key=value")),
            )
        })
}

/// Read a model's `-- pqflow:` header.
pub fn parse_header(sql: &str) -> Result<ModelSettings> {
    let mut settings = ModelSettings::default();
    for line in header_lines(sql) {
        let (key, value) = line?;
        let twice = || anyhow::anyhow!("{key} is set twice in the header");
        match key {
            "partition_by" => {
                if settings.partition_by.is_some() {
                    return Err(twice());
                }
                settings.partition_by = Some(parse_list("partition_by", value)?);
            }
            "materialized" => {
                if settings.materialized.is_some() {
                    return Err(twice());
                }
                settings.materialized = Some(match parse_string(value)?.as_str() {
                    "table" => Materialized::Table,
                    "incremental" => Materialized::Incremental,
                    "view" => Materialized::View,
                    other => {
                        bail!("materialized must be table, incremental or view, got '{other}'")
                    }
                });
            }
            "updated_at" => {
                if settings.updated_at.is_some() {
                    return Err(twice());
                }
                settings.updated_at = Some(parse_string(value)?);
            }
            "lookback" => {
                if settings.lookback.is_some() {
                    return Err(twice());
                }
                settings.lookback = Some(parse_string(value)?);
            }
            "refresh" => {
                if settings.refresh.is_some() {
                    return Err(twice());
                }
                settings.refresh = Some(parse_tiers(value)?);
            }
            "target_rows_per_file" => {
                if settings.target_rows_per_file.is_some() {
                    return Err(twice());
                }
                settings.target_rows_per_file = Some(
                    value
                        .parse::<i64>()
                        .ok()
                        .and_then(|n| usize::try_from(n).ok())
                        .filter(|n| *n > 0)
                        .with_context(|| {
                            format!(
                                "target_rows_per_file must be a positive whole number, \
                                 got '{value}'"
                            )
                        })?,
                );
            }
            "on_schema_change" => {
                if settings.on_schema_change.is_some() {
                    return Err(twice());
                }
                settings.on_schema_change = Some(match parse_string(value)?.as_str() {
                    "fail" => OnSchemaChange::Fail,
                    "append_new_columns" => OnSchemaChange::AppendNewColumns,
                    other => {
                        bail!("on_schema_change must be fail or append_new_columns, got '{other}'")
                    }
                });
            }
            "memory_limit" => {
                if settings.memory_limit.is_some() {
                    return Err(twice());
                }
                settings.memory_limit = Some(RawLimit::Text(parse_string(value)?));
            }
            "keep_snapshots" => {
                if settings.keep_snapshots.is_some() {
                    return Err(twice());
                }
                settings.keep_snapshots = Some(value.parse::<u32>().ok().with_context(|| {
                    format!("keep_snapshots must be a whole number of 0 or more, got '{value}'")
                })?);
            }
            "compression" => {
                if settings.compression.is_some() {
                    return Err(twice());
                }
                settings.compression = Some(parse_string(value)?);
            }
            "max_row_group_size" => {
                if settings.max_row_group_size.is_some() {
                    return Err(twice());
                }
                settings.max_row_group_size = Some(
                    value
                        .parse()
                        .map_or_else(|_| RawRows::Other(value.to_string()), RawRows::Whole),
                );
            }
            "bloom_filter_columns" => {
                if settings.bloom_filter_columns.is_some() {
                    return Err(twice());
                }
                settings.bloom_filter_columns = Some(parse_list("bloom_filter_columns", value)?);
            }
            "statistics" => {
                if settings.statistics.is_some() {
                    return Err(twice());
                }
                settings.statistics = Some(parse_string(value)?);
            }
            "sort_by" => {
                if settings.sort_by.is_some() {
                    return Err(twice());
                }
                settings.sort_by = Some(parse_list("sort_by", value)?);
            }
            "unique_key" => {
                if settings.unique_key.is_some() {
                    return Err(twice());
                }
                settings.unique_key = Some(parse_list("unique_key", value)?);
            }
            "max_page_rows" => {
                if settings.max_page_rows.is_some() {
                    return Err(twice());
                }
                settings.max_page_rows = Some(
                    value
                        .parse()
                        .map_or_else(|_| RawRows::Other(value.to_string()), RawRows::Whole),
                );
            }
            "writer_version" => {
                if settings.writer_version.is_some() {
                    return Err(twice());
                }
                settings.writer_version = Some(RawText::Text(parse_string(value)?));
            }
            "encodings" => {
                if settings.encodings.is_some() {
                    return Err(twice());
                }
                settings.encodings = Some(parse_encodings(value)?);
            }
            "cluster" => {
                if settings.cluster.is_some() {
                    return Err(twice());
                }
                settings.cluster = Some(match parse_string(value)?.as_str() {
                    "always" => ClusterRule::Always,
                    "never" => ClusterRule::Never,
                    other => bail!("cluster must be always or never, got '{other}'"),
                });
            }
            "publish" => bail!("publish can be set only in pqflow.toml, under [models.<name>]"),
            other => bail!(
                "unknown setting '{other}' in header (expected {})",
                expected_keys()
            ),
        }
    }
    Ok(settings)
}

/// `country`, `country,region`, `"country"` or `["country", "region"]`.
fn parse_list(setting: &str, value: &str) -> Result<Vec<String>> {
    let items = if value.starts_with('[') || value.starts_with('"') {
        let mut table: toml::Table = toml::from_str(&format!("v = {value}"))
            .with_context(|| format!("'{value}' is not a TOML string or array"))?;
        match table.remove("v") {
            Some(toml::Value::String(s)) => vec![s],
            Some(toml::Value::Array(items)) => items
                .into_iter()
                .map(|v| match v {
                    toml::Value::String(s) => Ok(s),
                    other => bail!("{setting} entries must be strings, got {other}"),
                })
                .collect::<Result<_>>()?,
            _ => bail!("'{value}' is not a string or array of strings"),
        }
    } else {
        value.split(',').map(|s| s.trim().to_string()).collect()
    };
    if items.is_empty() || items.iter().any(String::is_empty) {
        bail!("{setting} '{value}' has an empty column name");
    }
    Ok(items)
}

/// `{ order_id = "delta_binary_packed" }`, as in `pqflow.toml`.
fn parse_encodings(value: &str) -> Result<BTreeMap<String, RawText>> {
    #[derive(Deserialize)]
    struct Encodings {
        v: BTreeMap<String, RawText>,
    }
    let encodings: Encodings = toml::from_str(&format!("v = {value}"))
        .with_context(|| format!("'{value}' is not a TOML table of column = \"encoding\""))?;
    Ok(encodings.v)
}

/// `[{ within = "3 days", every = "run" }, ...]`, as in `pqflow.toml`.
fn parse_tiers(value: &str) -> Result<Vec<RefreshTier>> {
    #[derive(Deserialize)]
    struct Tiers {
        v: Vec<RefreshTier>,
    }
    let tiers: Tiers = toml::from_str(&format!("v = {value}")).with_context(|| {
        format!("'{value}' is not a TOML array of {{ within = \"N days\", every = ... }} tables")
    })?;
    Ok(tiers.v)
}

/// `name` or `"name"`.
fn parse_string(value: &str) -> Result<String> {
    let text = if value.starts_with('"') {
        let mut table: toml::Table = toml::from_str(&format!("v = {value}"))
            .with_context(|| format!("'{value}' is not a TOML string"))?;
        match table.remove("v") {
            Some(toml::Value::String(s)) => s,
            _ => bail!("'{value}' is not a string"),
        }
    } else {
        value.to_string()
    };
    if text.is_empty() {
        bail!("empty value");
    }
    Ok(text)
}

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
    fn pick<T: Clone>(name: &str, field: &str, a: &Option<T>, b: &Option<T>) -> Result<Option<T>> {
        match (a, b) {
            (Some(_), Some(_)) => bail!(
                "model '{name}' sets {field} in both its header and [models.{name}]; keep one"
            ),
            (a, b) => Ok(a.clone().or_else(|| b.clone())),
        }
    }
    Ok(ModelSettings {
        partition_by: pick(
            name,
            "partition_by",
            &header.partition_by,
            &config.partition_by,
        )?,
        materialized: pick(
            name,
            "materialized",
            &header.materialized,
            &config.materialized,
        )?,
        updated_at: pick(name, "updated_at", &header.updated_at, &config.updated_at)?,
        lookback: pick(name, "lookback", &header.lookback, &config.lookback)?,
        refresh: pick(name, "refresh", &header.refresh, &config.refresh)?,
        target_rows_per_file: pick(
            name,
            "target_rows_per_file",
            &header.target_rows_per_file,
            &config.target_rows_per_file,
        )?,
        on_schema_change: pick(
            name,
            "on_schema_change",
            &header.on_schema_change,
            &config.on_schema_change,
        )?,
        memory_limit: pick(
            name,
            "memory_limit",
            &header.memory_limit,
            &config.memory_limit,
        )?,
        cluster: pick(name, "cluster", &header.cluster, &config.cluster)?,
        keep_snapshots: pick(
            name,
            "keep_snapshots",
            &header.keep_snapshots,
            &config.keep_snapshots,
        )?,
        compression: pick(
            name,
            "compression",
            &header.compression,
            &config.compression,
        )?,
        max_row_group_size: pick(
            name,
            "max_row_group_size",
            &header.max_row_group_size,
            &config.max_row_group_size,
        )?,
        bloom_filter_columns: pick(
            name,
            "bloom_filter_columns",
            &header.bloom_filter_columns,
            &config.bloom_filter_columns,
        )?,
        statistics: pick(name, "statistics", &header.statistics, &config.statistics)?,
        sort_by: pick(name, "sort_by", &header.sort_by, &config.sort_by)?,
        unique_key: pick(name, "unique_key", &header.unique_key, &config.unique_key)?,
        max_page_rows: pick(
            name,
            "max_page_rows",
            &header.max_page_rows,
            &config.max_page_rows,
        )?,
        writer_version: pick(
            name,
            "writer_version",
            &header.writer_version,
            &config.writer_version,
        )?,
        encodings: pick(name, "encodings", &header.encodings, &config.encodings)?,
        // Never in a header.
        publish: config.publish.clone(),
    })
}

/// Where the model's output is copied after each build.
pub fn publish(name: &str, settings: &ModelSettings) -> Result<Option<Publish>> {
    settings
        .publish
        .clone()
        .transpose()
        .map_err(|e| anyhow::anyhow!("model '{name}': publish {e}"))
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
