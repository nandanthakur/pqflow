//! A model's `publish` setting: the database table its output is copied into.
//!
//! A bad one is kept as its error, because only `settings` knows the model's name.

use super::connection::Connection;
use super::{is_table_name, DatabaseKind};

/// The longest name Postgres keeps; it silently cuts a longer one.
pub(crate) const MAX_NAME: usize = 63;

const DEFAULT_SCHEMA: &str = "public";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    /// As written, with or without a schema.
    pub table: String,
    pub(crate) connection: Connection,
}

impl Publish {
    /// The error starts where "publish " ends, and never quotes the connection.
    pub(crate) fn parse(value: &toml::Value) -> Result<Self, String> {
        const SHAPE: &str = "must look like { type = \"postgres\", connection = \"${NAME}\", \
                             table = \"schema.table\" }";
        let table = value.as_table().ok_or(SHAPE)?;
        let known = ["type", "connection", "table"];
        if let Some(key) = table.keys().find(|k| !known.contains(&k.as_str())) {
            return Err(format!("has an unknown key '{key}'; it {SHAPE}"));
        }
        let text = |key: &str| match table.get(key) {
            Some(toml::Value::String(text)) => Ok(text.as_str()),
            Some(_) => Err(format!("{key} must be a string")),
            None => Err(format!("needs a {key}; it {SHAPE}")),
        };
        if text("type")? != DatabaseKind::Postgres.name() {
            return Err("type must be \"postgres\"".into());
        }
        let name = text("table")?;
        if !is_table_name(name) || name.split('.').any(|part| part.len() > MAX_NAME) {
            return Err(format!(
                "table \"{name}\" must be an identifier (letters, digits and _, not starting \
                 with a digit, at most {MAX_NAME} characters), optionally prefixed with one \
                 schema name and a dot"
            ));
        }
        Ok(Self {
            table: name.to_string(),
            connection: Connection::parse(DatabaseKind::Postgres, text("connection")?)?,
        })
    }

    #[cfg_attr(not(feature = "postgres"), allow(dead_code))]
    pub(crate) fn schema_and_table(&self) -> (&str, &str) {
        schema_and_table(&self.table)
    }
}

pub(crate) fn schema_and_table(name: &str) -> (&str, &str) {
    name.split_once('.').unwrap_or((DEFAULT_SCHEMA, name))
}
