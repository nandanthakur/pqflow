//! Publishing to a Postgres table. The settings are read in every build; `write` needs the
//! `postgres` feature.

#[cfg(feature = "postgres")]
mod write;

use crate::connectors::database::{postgres, Connection};
use crate::project::config::PUBLISH_SHAPE;
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Error, Result};
use std::sync::Arc;

/// The longest name Postgres keeps; it silently cuts a longer one.
const MAX_NAME: usize = 63;

pub(crate) struct Postgres;

struct PostgresTable {
    /// As written, with or without a schema.
    table: String,
    connection: Connection,
}

impl DestinationType for Postgres {
    fn name(&self) -> &str {
        postgres::TYPE.name
    }

    fn variables(&self) -> &[&str] {
        &["connection"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        let known = ["connection", "table"];
        if let Some(key) = settings.keys().find(|key| !known.contains(key)) {
            bail!("unknown key '{key}'; it {PUBLISH_SHAPE}");
        }
        let text = |key: &str| {
            let text = settings.optional_text(key)?;
            text.ok_or_else(|| anyhow!("needs a {key}; it {PUBLISH_SHAPE}"))
        };
        let table = text("table")?;
        if !is_table_name(table) || table.split('.').any(|part| part.len() > MAX_NAME) {
            bail!(
                "table \"{table}\" must be an identifier (letters, digits and _, not starting \
                 with a digit, at most {MAX_NAME} characters), optionally prefixed with one \
                 schema name and a dot"
            );
        }
        let connection = Connection::parse(&postgres::URL, text("connection")?);
        Ok(Arc::new(PostgresTable {
            table: table.to_string(),
            connection: connection.map_err(Error::msg)?,
        }))
    }
}

impl Destination for PostgresTable {
    fn table(&self) -> &str {
        &self.table
    }

    fn target(&self) -> String {
        postgres::target(&self.connection, &self.table)
    }

    #[cfg(not(feature = "postgres"))]
    fn check(&self) -> Result<()> {
        bail!(NO_SUPPORT)
    }

    #[cfg(feature = "postgres")]
    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(write::write_rows(self, rows))
    }

    /// `check` stops a run before this.
    #[cfg(not(feature = "postgres"))]
    fn write<'a>(&'a self, _: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async { bail!(NO_SUPPORT) })
    }
}

#[cfg(not(feature = "postgres"))]
const NO_SUPPORT: &str =
    "this build has no Postgres support; rebuild with `cargo build --features postgres`";
