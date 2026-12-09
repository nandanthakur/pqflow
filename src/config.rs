use anyhow::{Context, Result};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_output_dir")]
    pub output_dir: String,
    /// table name -> Parquet path (relative to project dir)
    pub sources: BTreeMap<String, String>,
    /// Per-model settings as `[models.<name>]`, plus the pre-M2 `order` list.
    #[serde(default)]
    pub models: Models,
    /// table -> column -> checks, e.g. `[tests.stg_orders] order_id = ["not_null"]`
    #[serde(default)]
    pub tests: BTreeMap<String, BTreeMap<String, Vec<Check>>>,
    /// Named aggregates as `[metrics.<name>]`, run by `pqflow metric`.
    #[serde(default)]
    pub metrics: BTreeMap<String, Metric>,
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

/// A column check. Each compiles to a query that must return no rows.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Check {
    NotNull,
    Unique,
    /// Compared as text, so numeric columns take values like `["1", "2"]`.
    AcceptedValues(Vec<String>),
}

#[derive(Debug, Default, Deserialize)]
pub struct Models {
    /// Pre-M2 configs listed the run order here; it is now inferred and ignored.
    #[serde(default)]
    pub order: Option<Vec<String>>,
    #[serde(flatten)]
    pub settings: BTreeMap<String, ModelSettings>,
}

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
    /// Most rows in one Parquet file of a directory output.
    #[serde(default, deserialize_with = "positive_rows")]
    pub target_rows_per_file: Option<usize>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Materialized {
    Table,
    Incremental,
    View,
}

fn default_output_dir() -> String {
    "target/pqflow".into()
}

impl Config {
    pub fn load(project: &Path) -> Result<Self> {
        let path = project.join("pqflow.toml");
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        let cfg: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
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
