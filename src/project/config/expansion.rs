//! Expands `${NAME}` in the keys of `pqflow.toml` that allow it.

use crate::util::expand::expand;
use anyhow::{bail, Result};
use std::env::VarError;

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

pub(super) fn expand_table(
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
