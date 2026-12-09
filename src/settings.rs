//! Per-model settings from a `-- pqflow: key=value` header in the model file.

use crate::config::ModelSettings;
use anyhow::{bail, Context, Result};

const PREFIX: &str = "pqflow:";

/// Read `-- pqflow:` lines from the comment block at the top of a model.
/// Parsing stops at the first line that is not blank or a `--` comment.
pub fn parse_header(sql: &str) -> Result<ModelSettings> {
    let mut settings = ModelSettings::default();
    for line in sql.lines().map(str::trim) {
        if line.is_empty() {
            continue;
        }
        let Some(comment) = line.strip_prefix("--") else {
            break;
        };
        let Some(setting) = comment.trim().strip_prefix(PREFIX) else {
            continue;
        };
        let (key, value) = setting
            .split_once('=')
            .with_context(|| format!("header line '{line}' is not key=value"))?;
        match key.trim() {
            "partition_by" => {
                if settings.partition_by.is_some() {
                    bail!("partition_by is set twice in the header");
                }
                settings.partition_by = Some(parse_list(value.trim())?);
            }
            other => bail!("unknown setting '{other}' in header (expected partition_by)"),
        }
    }
    Ok(settings)
}

/// `country`, `country,region`, `"country"` or `["country", "region"]`.
fn parse_list(value: &str) -> Result<Vec<String>> {
    let items = if value.starts_with('[') || value.starts_with('"') {
        let mut table: toml::Table = toml::from_str(&format!("v = {value}"))
            .with_context(|| format!("'{value}' is not a TOML string or array"))?;
        match table.remove("v") {
            Some(toml::Value::String(s)) => vec![s],
            Some(toml::Value::Array(items)) => items
                .into_iter()
                .map(|v| match v {
                    toml::Value::String(s) => Ok(s),
                    other => bail!("partition_by entries must be strings, got {other}"),
                })
                .collect::<Result<_>>()?,
            _ => bail!("'{value}' is not a string or array of strings"),
        }
    } else {
        value.split(',').map(|s| s.trim().to_string()).collect()
    };
    if items.is_empty() || items.iter().any(String::is_empty) {
        bail!("partition_by '{value}' has an empty column name");
    }
    Ok(items)
}
