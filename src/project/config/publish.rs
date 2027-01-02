//! A model's `publish` setting: where its output is copied to.
//!
//! It is kept as written until `dag` reads it with the type that it names, because only
//! there is the model's name known. It is one table, or a list of them.

use crate::project::connector::{quoted_list, Connectors, Destination, DestinationType, Settings};
use serde::Deserialize;
use std::fmt;
use std::sync::Arc;

/// What `publish` looks like, in errors.
pub(crate) const SHAPE: &str = "must look like { type = \"postgres\", connection = \"${NAME}\", \
                                table = \"schema.table\" }";

/// The setting as written.
#[derive(Clone, PartialEq, Deserialize)]
pub struct RawPublish(toml::Value);

impl RawPublish {
    /// Every destination, in the order of the setting. The error never quotes it.
    pub(crate) fn read(&self, types: &Connectors) -> Result<Vec<Publish>, String> {
        let toml::Value::Array(entries) = &self.0 else {
            return Ok(vec![Publish::read(&self.0, types)?]);
        };
        if entries.is_empty() {
            return Err(format!("the list is empty; an entry {SHAPE}"));
        }
        let read = |(n, entry)| {
            Publish::read(entry, types).map_err(|e| format!("entry {} of the list: {e}", n + 1))
        };
        entries.iter().enumerate().map(read).collect()
    }
}

/// The tables in a `publish` setting, each with its place in the list if it is one.
pub(super) fn entries(publish: &toml::Value) -> Vec<(Option<usize>, &toml::Table)> {
    match publish {
        toml::Value::Table(entry) => vec![(None, entry)],
        toml::Value::Array(list) => {
            let list = list.iter().enumerate();
            list.filter_map(|(n, entry)| Some((Some(n + 1), entry.as_table()?)))
                .collect()
        }
        _ => Vec::new(),
    }
}

/// `entries`, to change them.
pub(super) fn entries_mut(publish: &mut toml::Value) -> Vec<(Option<usize>, &mut toml::Table)> {
    match publish {
        toml::Value::Table(entry) => vec![(None, entry)],
        toml::Value::Array(list) => {
            let list = list.iter_mut().enumerate();
            list.filter_map(|(n, entry)| Some((Some(n + 1), entry.as_table_mut()?)))
                .collect()
        }
        _ => Vec::new(),
    }
}

/// How errors name an entry: `publish`, or `publish entry 2` in a list.
pub(super) fn entry_name(place: Option<usize>) -> String {
    match place {
        Some(place) => format!("publish entry {place}"),
        None => "publish".to_string(),
    }
}

impl Publish {
    fn read(entry: &toml::Value, types: &Connectors) -> Result<Self, String> {
        let table = entry.as_table().ok_or(SHAPE)?;
        let kind = match table.get("type") {
            Some(toml::Value::String(kind)) => kind,
            Some(_) => return Err("type must be a string".into()),
            None => return Err(format!("needs a type; it {SHAPE}")),
        };
        let destination = types.destination(kind).ok_or_else(|| {
            let names = types.destinations().map(DestinationType::name);
            format!("type must be {}", quoted_list(names, "or"))
        })?;
        let mut table = table.clone();
        let together = match table.remove("together") {
            None => None,
            Some(toml::Value::String(name)) if !name.trim().is_empty() => Some(name),
            Some(_) => return Err("together must be a name, such as \"bi\"".into()),
        };
        let settings = Settings::new(format!("a {kind} destination"), table);
        let destination = destination.parse(&settings);
        Ok(Publish {
            kind: kind.clone(),
            destination: destination.map_err(|e| format!("{e:#}"))?,
            together,
        })
    }
}

/// One place that a run copies a model's output to.
#[derive(Clone)]
pub struct Publish {
    /// The `type`.
    pub kind: String,
    pub destination: Arc<dyn Destination>,
    /// The entries of several models with the same name here are published in one transaction, or
    /// none of them is.
    pub together: Option<String>,
}

// Both can hold a password.
impl fmt::Debug for RawPublish {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RawPublish")
    }
}

impl fmt::Debug for Publish {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Publish({} {})", self.kind, self.destination.table())
    }
}
