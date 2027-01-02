//! `[models]`: `ModelSettings` is the one list of what a model can set.
//!
//! The macro around it reads each field from `[models.<name>]` and from a header, and
//! merges the two. A new setting is a field here, then its rules in `settings`, its
//! place in the fingerprint (`state`) and its entry in the catalog. The order of the
//! fields is the order of the names in the `unknown setting` error.

use super::cluster::ClusterRule;
use super::header::{toml_value, HeaderValue};
use super::publish::RawPublish;
use super::values::{RawLimit, RawQuota, RawRows, RawText};
use anyhow::{bail, Context, Result};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, Deserialize)]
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

/// `true`, `false`, or the columns whose changes are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeepHistory {
    All(bool),
    Of(Vec<String>),
}

impl Default for KeepHistory {
    fn default() -> Self {
        Self::All(false)
    }
}

impl KeepHistory {
    fn read(value: &toml::Value) -> Option<Self> {
        match value {
            toml::Value::Boolean(all) => Some(Self::All(*all)),
            toml::Value::Array(columns) => {
                let columns = columns.iter().map(|c| c.as_str().map(str::to_string));
                columns.collect::<Option<_>>().map(Self::Of)
            }
            _ => None,
        }
    }

    pub(crate) fn is_on(&self) -> bool {
        *self != Self::All(false)
    }

    /// The columns whose changes are kept; empty for all of them.
    pub(crate) fn columns(self) -> Vec<String> {
        match self {
            Self::All(_) => Vec::new(),
            Self::Of(columns) => columns,
        }
    }
}

const HISTORY: &str = "keep_history must be true, false or a list of columns";

impl<'de> Deserialize<'de> for KeepHistory {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = toml::Value::deserialize(d)?;
        Self::read(&value).ok_or_else(|| D::Error::custom(format!("{HISTORY}, got {value}")))
    }
}

impl HeaderValue for KeepHistory {
    fn read(_: &str, text: &str) -> Result<Self> {
        let value = toml_value(text).ok();
        let history = value.as_ref().and_then(Self::read);
        history.with_context(|| format!("{HISTORY}, got '{text}'"))
    }
}

model_settings! {
    /// Settings for one model, from `[models.<name>]` or the model's
    /// `-- pqflow:` header.
    #[derive(Debug, Default, Clone, PartialEq, Deserialize)]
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
        /// What a new value of a variable does to the output of an incremental model.
        #[serde(default)]
        pub on_vars_change: Option<OnVarsChange>,
        /// Whether `--full-refresh` may rebuild an incremental model; validated in `settings`.
        #[serde(default)]
        pub full_refresh: Option<bool>,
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
        /// Whether a merge drops the rows whose key the SELECT doesn't have any more.
        #[serde(default)]
        pub delete_missing: Option<bool>,
        /// Most rows, or the largest share, that a run may delete because the SELECT doesn't have
        /// them any more; validated in `quarantine`.
        #[serde(default)]
        pub max_deleted: Option<RawQuota>,
        /// The condition of a row that a merge drops; validated in `settings`.
        #[serde(default)]
        pub delete_when: Option<String>,
        /// The condition of a row whose key a merge erases, from the snapshots too; validated in
        /// `settings`.
        #[serde(default)]
        pub erase_when: Option<String>,
        /// Whether a merge keeps the versions that a changed row replaces, or the columns that make a
        /// new version of it.
        #[serde(default)]
        pub keep_history: Option<KeepHistory>,
        /// `"N days"`, or a number for an `updated_at` that counts: how far before the newest row a
        /// merge reads again, for rows that arrive after newer ones; validated in `settings`.
        #[serde(default)]
        pub late: Option<RawText>,
        /// Whether the output is replaced before or after its tests in a run with `--test`.
        #[serde(default)]
        pub replace: Option<Replace>,
        /// Most rows, or the largest share, that a run may put into quarantine; validated in
        /// `quarantine`.
        #[serde(default)]
        pub max_quarantined: Option<RawQuota>,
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
        /// Names for groups of models, which `--select` takes; validated in `settings`.
        #[serde(default)]
        pub tags: Option<Vec<String>>,
        /// What a row of the output is, for the catalog.
        #[serde(default)]
        pub description: Option<String>,
        /// Who answers for the model, for the catalog.
        #[serde(default)]
        pub owner: Option<String>,
        /// Where a run copies the output; read by `Dag::load_with`.
        #[serde(default)]
        pub publish: Option<RawPublish>,
    }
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
    count("keep_snapshots", d)
}

fn count<'de, D: Deserializer<'de>>(key: &str, d: D) -> Result<Option<u32>, D::Error> {
    let invalid = |got: &dyn std::fmt::Display| {
        D::Error::custom(format!(
            "{key} must be a whole number of 0 or more, got {got}"
        ))
    };
    Option::<i64>::deserialize(d)
        .map_err(|e| invalid(&e))?
        .map(|n| u32::try_from(n).map_err(|_| invalid(&n)))
        .transpose()
}

pub(super) fn default_keep_snapshots<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    Ok(snapshot_count(d)?.unwrap_or(0))
}

pub(super) fn keep_runs<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    Ok(count("keep_runs", d)?.unwrap_or(0))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Materialized {
    Table,
    Incremental,
    View,
}

/// How an incremental append treats columns that are not in the output yet, or of another type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaChange {
    /// An added column fails the append.
    #[default]
    Fail,
    /// An added column is written; older rows read it as NULL.
    AppendNewColumns,
    /// As `AppendNewColumns`, and a column gets a wider type when no value can change by it.
    Widen,
}

/// When `run --test` puts the new output of a model in place of the old one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Replace {
    /// Once it is built. The tests keep it from other models and from being published.
    #[default]
    BeforeTests,
    /// Once it has passed the tests that need no later model.
    AfterTests,
}

/// What an incremental model does when a variable that it uses has another value than in its
/// last run, or a table that it reads was rebuilt for that reason.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnVarsChange {
    /// It is built whole, from the rows that the source has now.
    #[default]
    Rebuild,
    /// It keeps its rows and adds the new ones, as with the same value.
    Append,
}
