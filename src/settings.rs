//! Per-model settings from a `-- pqflow: key=value` header in the model file.

use crate::config::{Materialized, ModelSettings, OnSchemaChange};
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
        let (key, value) = (key.trim(), value.trim());
        let twice = || anyhow::anyhow!("{key} is set twice in the header");
        match key {
            "partition_by" => {
                if settings.partition_by.is_some() {
                    return Err(twice());
                }
                settings.partition_by = Some(parse_list(value)?);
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
            other => bail!(
                "unknown setting '{other}' in header (expected partition_by, materialized, \
                 updated_at, lookback, target_rows_per_file or on_schema_change)"
            ),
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

/// The window of a `lookback = "N days"` setting, in days.
pub fn lookback_days(name: &str, settings: &ModelSettings) -> Result<Option<u32>> {
    let Some(text) = &settings.lookback else {
        return Ok(None);
    };
    if settings.materialized != Some(Materialized::Incremental) {
        bail!("model '{name}' sets lookback but is not materialized = incremental");
    }
    let invalid = || {
        anyhow::anyhow!(
            "model '{name}' has lookback '{text}'; expected a whole number of days like \"3 days\""
        )
    };
    let mut words = text.split_whitespace();
    match (words.next(), words.next(), words.next()) {
        (Some(n), Some(unit), None) => {
            if !n.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            let days: u32 = n.parse().map_err(|_| invalid())?;
            // The window is subtracted from an `i32` day number.
            let unit_ok = unit == "days" || (unit == "day" && days == 1);
            if days == 0 || i32::try_from(days).is_err() || !unit_ok {
                return Err(invalid());
            }
            Ok(Some(days))
        }
        _ => Err(invalid()),
    }
}
