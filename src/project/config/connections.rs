//! `[connections]`: databases that sources and `publish` use by name.
//!
//! `fill_in` copies each connection into the tables that name it, before variables are
//! expanded. What reads the config after that sees a source or `publish` with everything
//! written in it, so connectors, skipping and publishing know nothing of names, and the
//! variables of a connection that nothing uses are never read.
//!
//! A `connection` without a `type` is a name. No error quotes one that isn't known: it may
//! be an address with a password.

use super::publish::{entries_mut, entry_name};
use crate::project::connector::{quoted_list, Connectors, DestinationType, Settings, SourceType};
use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;

const SHAPE: &str = "{ type = \"postgres\", connection = \"${NAME}\" }";

/// Which connection each source and each model's `publish` names, for the errors about its
/// variables.
#[derive(Default)]
pub(super) struct Named {
    sources: BTreeMap<String, String>,
    /// By model and place in the list.
    publish: BTreeMap<(String, Option<usize>), String>,
}

impl Named {
    pub(super) fn source(&self, name: &str) -> String {
        with_connection(format!("source '{name}'"), self.sources.get(name))
    }

    pub(super) fn publish(&self, model: &str, place: Option<usize>) -> String {
        let used = self.publish.get(&(model.to_string(), place));
        with_connection(format!("model '{model}' {}", entry_name(place)), used)
    }
}

fn with_connection(owner: String, connection: Option<&String>) -> String {
    match connection {
        Some(connection) => format!("{owner} (connection '{connection}')"),
        None => owner,
    }
}

/// Takes `[connections]` out of `config`, and puts each of them where its name is.
pub(super) fn fill_in(config: &mut toml::Table, types: &Connectors) -> Result<Named> {
    let connections = match config.remove("connections") {
        None => return Ok(Named::default()),
        Some(toml::Value::Table(connections)) => connections,
        Some(_) => bail!("connections must be a table, with a line such as shop = {SHAPE}"),
    };
    for (name, connection) in &connections {
        check(connection, types).with_context(|| format!("connection '{name}'"))?;
    }
    let mut named = Named::default();
    for (name, source) in tables(config.get_mut("sources")) {
        let used = fill(source, &connections)
            .and_then(|used| {
                used.map(|used| can_be_read(used, source, types))
                    .transpose()
            })
            .with_context(|| format!("source '{name}'"))?;
        named.sources.extend(used.map(|used| (name.clone(), used)));
    }
    for (name, model) in tables(config.get_mut("models")) {
        let Some(publish) = model.get_mut("publish") else {
            continue;
        };
        for (place, publish) in entries_mut(publish) {
            let used = fill(publish, &connections)
                .and_then(|used| {
                    used.map(|used| can_be_published_to(used, publish, types))
                        .transpose()
                })
                .with_context(|| format!("model '{name}': {}", entry_name(place)))?;
            let used = used.map(|used| ((name.clone(), place), used));
            named.publish.extend(used);
        }
    }
    Ok(named)
}

fn tables(
    value: Option<&mut toml::Value>,
) -> impl Iterator<Item = (&String, &mut toml::Table)> + '_ {
    value
        .and_then(toml::Value::as_table_mut)
        .into_iter()
        .flat_map(|entries| entries.iter_mut())
        .filter_map(|(name, value)| Some((name, value.as_table_mut()?)))
}

/// The keys of a type that say where and how to connect; `None` when it has no `connection`.
fn keys_of<'a>(kind: &str, types: &'a Connectors) -> Option<Vec<&'a str>> {
    let source = types.source(kind).map_or(&[][..], SourceType::variables);
    let destination = types
        .destination(kind)
        .map_or(&[][..], DestinationType::variables);
    let more = destination.iter().filter(|key| !source.contains(key));
    let keys: Vec<&str> = source.iter().chain(more).copied().collect();
    keys.contains(&"connection").then_some(keys)
}

fn check(connection: &toml::Value, types: &Connectors) -> Result<()> {
    let toml::Value::Table(connection) = connection else {
        bail!("must look like {SHAPE}");
    };
    let sources = types.sources().map(SourceType::name);
    let others = types.destinations().map(DestinationType::name);
    let others = others.filter(|name| types.source(name).is_none());
    let names = sources.chain(others);
    let names = quoted_list(names.filter(|name| keys_of(name, types).is_some()), "or");
    let kind = match connection.get("type") {
        Some(toml::Value::String(kind)) => kind,
        Some(_) => bail!("type must be a string ({names})"),
        None => bail!("needs a type ({names})"),
    };
    let Some(keys) = keys_of(kind, types) else {
        if types.source(kind).is_some() || types.destination(kind).is_some() {
            bail!("\"{kind}\" has no connection to name; type must be {names}");
        }
        bail!("type must be {names}");
    };
    Settings::new(format!("a {kind} connection"), connection.clone()).only(&keys)?;
    if connection.len() == 1 {
        bail!("has only a type; it must look like {SHAPE}");
    }
    Ok(())
}

/// Replaces the name in `entry` with the keys of its connection, and returns it. `None` when
/// `entry` names none.
fn fill(entry: &mut toml::Table, connections: &toml::Table) -> Result<Option<String>> {
    if entry.contains_key("type") {
        return Ok(None);
    }
    let Some(name) = entry.get("connection") else {
        return Ok(None);
    };
    let known = name
        .as_str()
        .and_then(|name| connections.get_key_value(name));
    let Some((name, toml::Value::Table(connection))) = known else {
        let names = match connections.is_empty() {
            true => "none".to_string(),
            false => quoted_list(connections.keys().map(String::as_str), "and"),
        };
        bail!(
            "its connection isn't one of [connections], which has {names}; an address needs a \
             type next to it"
        );
    };
    let twice = |key: &&String| *key != "connection" && entry.contains_key(*key);
    if let Some(key) = connection.keys().find(twice) {
        bail!("\"{key}\" is set by the connection '{name}' already");
    }
    entry.remove("connection");
    entry.extend(connection.clone());
    Ok(Some(name.clone()))
}

fn kind_of(entry: &toml::Table) -> &str {
    let kind = entry.get("type").and_then(toml::Value::as_str);
    kind.unwrap_or_default()
}

fn can_be_read(name: String, source: &toml::Table, types: &Connectors) -> Result<String> {
    let kind = kind_of(source);
    if types.source(kind).is_none() {
        bail!("the connection '{name}' has the type \"{kind}\", which can only be published to");
    }
    Ok(name)
}

fn can_be_published_to(name: String, publish: &toml::Table, types: &Connectors) -> Result<String> {
    let kind = kind_of(publish);
    if types.destination(kind).is_none() {
        let names = types.destinations().map(DestinationType::name);
        let names = names.filter(|name| keys_of(name, types).is_some());
        bail!(
            "the connection '{name}' has the type \"{kind}\", which can only be a source; a \
             model can be published to {}",
            quoted_list(names, "or")
        );
    }
    Ok(name)
}
