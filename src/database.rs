//! Database sources: one table each, only ever read. Each type needs the Cargo
//! feature of its name; a build without it still loads the project.
//!
//! A database type is one file. Its `TYPE` says what the config needs in every build, and
//! how to open a table in a build with the feature. A new type is that file, its `mod`
//! line, its line in `TYPES` and its feature in `Cargo.toml`; a server that takes SQL
//! implements `server::Server`, and its feature turns on `database-server`. So does DuckDB,
//! a file. One that lists its columns another way calls `table::provider`, and its feature
//! turns on `database-table`. One with a query language of its own implements `scan::Source`,
//! and its feature turns on `database-scan`.
//!
//! `config` reads this module, so nothing here imports `config`.
//!
//! A table on a server has no path, so it is in none of the lists of source
//! locations. Changes in a database can't be seen from outside, so a model that reads
//! one is never skipped, and `--watch` doesn't watch it.
//!
//! Tests: `tests/it/db_source_load.rs` needs no feature, `tests/it/sqlite_sources.rs` needs
//! `sqlite`, `tests/it/duckdb_sources.rs` needs `duckdb`, `tests/it/flight_sources.rs` needs
//! `flight_sql`, `tests/it/odbc_sources.rs` needs `odbc` and a driver, and
//! `tests/it/server_sources.rs`, `tests/it/mongodb_sources.rs` and
//! `tests/it/cassandra_sources.rs` need the server `scripts/db-test.sh` is given.

mod cassandra;
mod clickhouse;
mod connection;
mod duckdb;
mod flight_sql;
#[cfg(feature = "database-scan")]
#[cfg_attr(
    not(any(feature = "database-table", feature = "mongodb")),
    allow(dead_code)
)]
mod join_keys;
mod mongodb;
mod mssql;
mod mysql;
mod odbc;
mod oracle;
pub(crate) mod postgres;
// Cassandra uses only how it names a source in errors.
#[cfg(feature = "database-scan")]
#[cfg_attr(
    not(any(feature = "database-table", feature = "mongodb")),
    allow(dead_code)
)]
mod scan;
#[cfg(feature = "database-server")]
mod server;
mod sqlite;
#[cfg(feature = "database-table")]
pub(crate) mod table;

pub(crate) use connection::has_written_password;
pub use connection::{Connection, RawConnection};

use connection::ServerUrl;
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use std::fmt;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

/// Every type, in the order messages list them.
pub(crate) static TYPES: [&DatabaseType; 11] = [
    &postgres::TYPE,
    &mysql::TYPE,
    &sqlite::TYPE,
    &duckdb::TYPE,
    &clickhouse::TYPE,
    &mssql::TYPE,
    &oracle::TYPE,
    &flight_sql::TYPE,
    &odbc::TYPE,
    &mongodb::TYPE,
    &cassandra::TYPE,
];

pub struct DatabaseType {
    /// The `type` value, which is also the Cargo feature.
    pub name: &'static str,
    pub title: &'static str,
    form: Form,
}

/// Where a type's databases are, and how one of their tables is opened. `open` is
/// `None` in a build without the feature.
enum Form {
    /// A local file.
    File { open: Option<OpenFile> },
    Server {
        url: ServerUrl,
        open: Option<OpenServer>,
    },
    /// Whatever the type itself makes sense of. `check` never quotes it in its error.
    Raw {
        check: fn(&str) -> std::result::Result<(), String>,
        open: Option<OpenRaw>,
    },
    /// A server of documents: a table may have any name, and the source may declare its
    /// columns. `check` never quotes the connection in its error.
    Documents {
        schemes: &'static [&'static str],
        check: fn(&str) -> std::result::Result<(), String>,
        column_type: ColumnType,
        open: Option<OpenDocuments>,
    },
}

/// Takes the source's name, the table, and the file's path as resolved and as written.
type OpenFile = for<'a> fn(&'a str, &'a str, &'a str, &'a str) -> Opening<'a>;

/// Takes the source's name, the table and the connection.
type OpenServer = for<'a> fn(&'a str, &'a str, &'a Connection) -> Opening<'a>;

/// Takes the source's name, the table and the connection.
type OpenRaw = for<'a> fn(&'a str, &'a str, &'a RawConnection) -> Opening<'a>;

/// Takes the source's name, the table, the connection and the declared columns.
type OpenDocuments =
    for<'a> fn(&'a str, &'a str, &'a RawConnection, &'a [(String, DataType)]) -> Opening<'a>;

/// Reads the type a source declares for a column.
type ColumnType = fn(&str) -> std::result::Result<DataType, String>;

type Opening<'a> = Pin<Box<dyn Future<Output = Result<Arc<dyn TableProvider>>> + Send + 'a>>;

impl DatabaseType {
    pub fn find(name: &str) -> Option<&'static Self> {
        TYPES.into_iter().find(|t| t.name == name)
    }

    /// The URL schemes that are this type's alone.
    pub(crate) fn schemes(&self) -> &'static [&'static str] {
        match &self.form {
            Form::File { .. } | Form::Raw { .. } => &[],
            Form::Server { url, .. } if url.web => &[],
            Form::Server { url, .. } => url.schemes,
            Form::Documents { schemes, .. } => schemes,
        }
    }

    /// Whether a table may have any name.
    pub(crate) fn takes_any_name(&self) -> bool {
        matches!(self.form, Form::Documents { .. })
    }

    /// Reads a type a source declares for a column; `None` when this type's tables have
    /// columns of their own.
    pub(crate) fn column_type(&self) -> Option<ColumnType> {
        match self.form {
            Form::Documents { column_type, .. } => Some(column_type),
            _ => None,
        }
    }

    /// Reads a `connection`. The error never quotes it.
    pub fn locate(&self, connection: &str) -> std::result::Result<DatabaseAt, String> {
        match &self.form {
            Form::File { .. } if connection.contains("://") => {
                Err("connection must be a local file path, not a URL".into())
            }
            Form::File { .. } => Ok(DatabaseAt::File(connection.to_string())),
            Form::Server { url, .. } => Connection::parse(url, connection).map(DatabaseAt::Server),
            Form::Raw { check, .. } | Form::Documents { check, .. } => {
                check(connection)?;
                Ok(DatabaseAt::Raw(RawConnection(connection.to_string())))
            }
        }
    }
}

impl fmt::Debug for DatabaseType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.title)
    }
}

impl PartialEq for DatabaseType {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for DatabaseType {}

/// One table of a database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    pub kind: &'static DatabaseType,
    /// An identifier, optionally prefixed with `schema.`; any name where `kind` takes one.
    pub table: String,
    /// As the source declares them; empty when the database is asked.
    pub columns: Vec<(String, DataType)>,
    /// As `kind` located it.
    pub at: DatabaseAt,
}

/// Where a database is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseAt {
    /// A local file, as written.
    File(String),
    Server(Connection),
    Raw(RawConnection),
}

impl Database {
    /// The database's file, if it is known to be one.
    pub fn path(&self) -> Option<&str> {
        match &self.at {
            DatabaseAt::File(path) => Some(path),
            DatabaseAt::Server(_) | DatabaseAt::Raw(_) => None,
        }
    }
}

/// Registers the table of a database source under `name`.
pub(crate) async fn register(
    ctx: &SessionContext,
    project: &Path,
    name: &str,
    database: &Database,
) -> Result<()> {
    let Database {
        kind,
        table,
        columns,
        at,
    } = database;
    let unsupported = || {
        DataFusionError::Plan(format!(
            "source '{name}' is a {} source, but this build has no {} support; \
             rebuild with `cargo build --features {}`",
            kind.name, kind.title, kind.name
        ))
    };
    let provider = match (&kind.form, at) {
        (Form::File { open }, DatabaseAt::File(written)) => {
            let open = open.ok_or_else(unsupported)?;
            let path = project.join(written);
            open(name, table, &path.to_string_lossy(), written).await?
        }
        (Form::Server { open, .. }, DatabaseAt::Server(connection)) => {
            let open = open.ok_or_else(unsupported)?;
            open(name, table, connection).await?
        }
        (Form::Raw { open, .. }, DatabaseAt::Raw(connection)) => {
            let open = open.ok_or_else(unsupported)?;
            open(name, table, connection).await?
        }
        (Form::Documents { open, .. }, DatabaseAt::Raw(connection)) => {
            let open = open.ok_or_else(unsupported)?;
            open(name, table, connection, columns).await?
        }
        _ => unreachable!("source '{name}' was located by its own type"),
    };
    ctx.register_table(name, provider)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_type_has_a_feature_and_shares_no_name_or_scheme() {
        let manifest: toml::Table = include_str!("../Cargo.toml").parse().unwrap();
        for (i, kind) in TYPES.iter().enumerate() {
            assert!(manifest["features"].get(kind.name).is_some(), "{kind:?}");
            for other in &TYPES[..i] {
                assert_ne!(kind.name, other.name);
                assert!(
                    !kind.schemes().iter().any(|s| other.schemes().contains(s)),
                    "{kind:?} and {other:?}"
                );
            }
        }
    }
}
