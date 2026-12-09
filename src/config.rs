use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_output_dir")]
    pub output_dir: String,
    /// table name -> Parquet path (relative to project dir)
    pub sources: BTreeMap<String, String>,
    /// Pre-M2 configs listed the run order here; it is now inferred.
    #[serde(default)]
    pub models: Option<LegacyModels>,
    /// table -> column -> checks, e.g. `[tests.stg_orders] order_id = ["not_null"]`
    #[serde(default)]
    pub tests: BTreeMap<String, BTreeMap<String, Vec<Check>>>,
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

#[derive(Debug, Deserialize)]
pub struct LegacyModels {
    #[serde(default)]
    pub order: Option<Vec<String>>,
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
        self.models.as_ref().is_some_and(|m| m.order.is_some())
    }

    pub fn source_names(&self) -> BTreeSet<String> {
        self.sources.keys().cloned().collect()
    }
}
