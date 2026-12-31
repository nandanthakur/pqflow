//! A model's `publish` setting: where its output is copied to.
//!
//! It is kept as written until `dag` reads it with the type that it names, because only
//! there is the model's name known.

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
    /// The error never quotes the setting.
    pub(crate) fn read(&self, types: &Connectors) -> Result<Publish, String> {
        let table = self.0.as_table().ok_or(SHAPE)?;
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

/// Where a run copies a model's output.
#[derive(Clone)]
pub struct Publish {
    /// The `type`.
    pub kind: String,
    pub destination: Arc<dyn Destination>,
    /// Models with the same name here are published in one transaction, or none of them is.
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
