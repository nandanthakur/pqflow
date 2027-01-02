//! Expands `${NAME}` in the keys of `pqflow.toml` that allow it.

use super::connections::Named;
use super::publish::entries_mut;
use crate::project::connector::Connectors;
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

/// `expand_value` for text that may hold a password, which errors never quote.
fn expand_secret(
    secret: &mut toml::Value,
    label: &str,
    lookup: &impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<()> {
    // `expand` quotes the text around a malformed `${`, and that text may be a
    // password.
    if secret.as_str().is_some_and(|text| !is_expandable(text)) {
        bail!("{label} has a ${{ that is not a ${{NAME}} or ${{NAME:-default}}");
    }
    expand_value(secret, label, true, lookup)
}

/// Expands every text in the tables and lists of `value`.
fn expand_texts(
    value: &mut toml::Value,
    label: &str,
    lookup: &impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<()> {
    match value {
        toml::Value::Table(values) => {
            for (name, value) in values.iter_mut() {
                expand_texts(value, &format!("{label}.{name}"), lookup)?;
            }
            Ok(())
        }
        toml::Value::Array(values) => {
            for (i, value) in values.iter_mut().enumerate() {
                expand_texts(value, &format!("{label}[{i}]"), lookup)?;
            }
            Ok(())
        }
        // A text that is written empty is meant to be.
        toml::Value::String(text) if text.is_empty() => Ok(()),
        text => expand_secret(text, label, lookup),
    }
}

/// Expands each of `keys` that `table` sets, and the texts of one that is a table itself;
/// `owner` starts their labels.
fn expand_keys(
    table: &mut toml::Table,
    keys: &[&str],
    owner: &str,
    lookup: &impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<()> {
    for key in keys {
        let Some(value) = table.get_mut(*key) else {
            continue;
        };
        let label = format!("{owner} {key}");
        match value {
            toml::Value::Table(_) => expand_texts(value, &label, lookup)?,
            value if *key == "path" => expand_value(value, &label, true, lookup)?,
            value => expand_secret(value, &label, lookup)?,
        }
    }
    Ok(())
}

pub(super) fn expand_table(
    table: &mut toml::Table,
    connectors: &Connectors,
    named: &Named,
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
            match value {
                toml::Value::Table(source) => {
                    // A file source has variables in its path, a connector in those of its type.
                    let kind = source.get("type").and_then(toml::Value::as_str);
                    let kind = kind.and_then(|kind| connectors.source(kind));
                    let keys = kind.map_or(&["path"][..], |kind| kind.variables());
                    expand_keys(source, keys, &named.source(name), lookup)?;
                }
                path => expand_value(path, &format!("source '{name}' path"), true, lookup)?,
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
            for (place, publish) in publish.map(entries_mut).unwrap_or_default() {
                let kind = publish.get("type").and_then(toml::Value::as_str);
                let keys = kind.and_then(|kind| connectors.destination(kind));
                let keys = keys.map_or(&[][..], |kind| kind.variables());
                expand_keys(publish, keys, &named.publish(name, place), lookup)?;
            }
        }
    }
    Ok(())
}
