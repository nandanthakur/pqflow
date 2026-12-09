use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_output_dir")]
    pub output_dir: String,
    /// table name -> Parquet path (relative to project dir)
    pub sources: BTreeMap<String, String>,
    pub models: Models,
}

#[derive(Debug, Deserialize)]
pub struct Models {
    /// Execution order. Each name maps to models/<name>.sql
    pub order: Vec<String>,
}

fn default_output_dir() -> String {
    "target/pqflow".into()
}

impl Config {
    pub fn load(project: &Path) -> Result<Self> {
        let path = project.join("pqflow.toml");
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
    }
}
