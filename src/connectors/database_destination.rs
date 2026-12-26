//! Publishing to a table of a database. The settings are read in every build; writing needs the
//! Cargo feature of the database's type, as reading it does.
//!
//! A type that can be written is one file here and its line in `TYPES`. The file says how the
//! connection's table is told from any other, and implements `table::Writer`; `table` has what
//! all of them share, such as which tables pqflow may write to.
//!
//! Tests: `tests/it/publish.rs`.

mod postgres;
#[cfg(feature = "postgres")]
mod table;

use crate::connectors::database::{Database, DatabaseAt, DatabaseType};
use crate::project::config::PUBLISH_SHAPE;
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Error, Result};
use std::sync::Arc;

/// Every type, in the order messages list them.
pub(crate) static TYPES: [&WritableType; 1] = [&postgres::TYPE];

pub(crate) struct WritableType {
    kind: &'static DatabaseType,
    /// The longest name of a table or a column.
    max_name: usize,
    /// One table of one database, whoever logs in: the same text however its connection is
    /// written.
    target: fn(&DatabaseAt, &str) -> String,
    /// `None` in a build without the feature.
    write: Option<Write>,
}

type Write = for<'a> fn(&'a DatabaseTable, Rows<'a>) -> BoxFuture<'a, Result<Written>>;

/// The `target` of a destination that is the table this source reads.
pub(crate) fn target(source: &Database) -> Option<String> {
    let kind = TYPES.into_iter().find(|t| t.kind == source.kind)?;
    Some((kind.target)(&source.at, &source.table))
}

struct DatabaseTable {
    kind: &'static WritableType,
    /// As written, with or without a schema.
    table: String,
    at: DatabaseAt,
}

impl DestinationType for &'static WritableType {
    fn name(&self) -> &str {
        self.kind.name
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
        if !is_table_name(table) || table.split('.').any(|part| part.len() > self.max_name) {
            bail!(
                "table \"{table}\" must be an identifier (letters, digits and _, not starting \
                 with a digit, at most {} characters), optionally prefixed with one \
                 schema name and a dot",
                self.max_name
            );
        }
        let at = self.kind.locate(text("connection")?).map_err(Error::msg)?;
        Ok(Arc::new(DatabaseTable {
            kind: self,
            table: table.to_string(),
            at,
        }))
    }
}

impl DatabaseTable {
    fn write(&self) -> Result<Write> {
        let DatabaseType { name, title, .. } = self.kind.kind;
        self.kind.write.ok_or_else(|| {
            anyhow!(
                "this build has no {title} support; rebuild with `cargo build --features {name}`"
            )
        })
    }
}

impl Destination for DatabaseTable {
    fn table(&self) -> &str {
        &self.table
    }

    fn target(&self) -> String {
        (self.kind.target)(&self.at, &self.table)
    }

    fn check(&self) -> Result<()> {
        self.write().map(drop)
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        match self.write() {
            Ok(write) => write(self, rows),
            Err(error) => Box::pin(async { Err(error) }),
        }
    }
}
