//! Databases: a source is one table of one, only ever read, and a model can be published to a
//! table of most. Each type needs the Cargo feature of its name; a build without it still loads
//! the project.
//!
//! A type is one module with a `Database`: its names, what its `connection` says, how a table is
//! opened, and how one is written if it can be. The code behind the feature is in the module's
//! `read` and `write`. A new type is that module, its `mod` line, its line in `with_databases`
//! and its feature in `Cargo.toml`; a server that takes SQL implements `shared::server::Server`,
//! and its feature turns on `database-server`. So does DuckDB, a file. One that lists its columns
//! another way calls `shared::select::provider`, and its feature turns on `database-table`. One
//! with a query language of its own implements `shared::scan::Source`, and its feature turns on
//! `database-scan`.
//!
//! `source` reads what `[sources]` sets for a type, and `destination` what `publish` does.
//!
//! A table on a server has no path, so it is in none of the lists of source
//! locations. Changes in a database can't be seen from outside, so a model that reads
//! one is never skipped, and `--watch` doesn't watch it.
//!
//! Tests: `tests/it/db_source_load.rs` needs no feature, `tests/it/sqlite_sources.rs` needs
//! `sqlite`, `tests/it/duckdb_sources.rs` needs `duckdb`, `tests/it/flight_sources.rs` needs
//! `flight_sql`, `tests/it/odbc_sources.rs` needs `odbc` and a driver, `tests/it/adbc_sources.rs` and `publish_adbc.rs`
//! need `adbc`, two drivers and a server, and
//! `tests/it/server_sources.rs`, `tests/it/mongodb_sources.rs` and
//! `tests/it/cassandra_sources.rs` need the server `scripts/db-test.sh` is given.

mod adbc;
mod cassandra;
pub mod clickhouse;
pub(crate) mod destination;
mod duckdb;
mod flight_sql;
mod mongodb;
pub mod mssql;
pub mod mysql;
mod odbc;
pub mod oracle;
pub mod postgres;
mod shared;
pub(crate) mod source;
mod sqlite;

pub use shared::connection::{Connection, ServerUrl};

use crate::project::config::PUBLISH_SHAPE;
use crate::project::connector::{Connectors, Settings};
use anyhow::{anyhow, Error, Result};
use datafusion::arrow::datatypes::DataType;
use destination::{PublishesTo, Writable};
use source::{Open, ReadsFrom};

/// Every type of database, in the order messages list them.
pub(crate) fn with_databases(connectors: Connectors) -> Connectors {
    let connectors = with::<postgres::Postgres>(connectors);
    let connectors = with::<mysql::Mysql>(connectors);
    let connectors = with::<sqlite::Sqlite>(connectors);
    let connectors = with::<duckdb::Duckdb>(connectors);
    let connectors = with::<clickhouse::Clickhouse>(connectors);
    let connectors = with::<mssql::Mssql>(connectors);
    let connectors = with::<oracle::Oracle>(connectors);
    let connectors = with::<flight_sql::FlightSql>(connectors);
    let connectors = with::<odbc::Odbc>(connectors);
    let connectors = with::<adbc::Adbc>(connectors);
    let connectors = with::<mongodb::Mongodb>(connectors);
    with::<cassandra::Cassandra>(connectors)
}

fn with<D: Database>(connectors: Connectors) -> Connectors {
    let connectors = connectors.with_source(ReadsFrom::<D>::new());
    match D::WRITE {
        Some(how) => connectors.with_destination(PublishesTo::<D>(how)),
        None => connectors,
    }
}

/// The `KEYS` of a server that pqflow stops waiting for.
const SERVER_KEYS: &[&str] = &["connection", shared::waits::KEY];

/// One type of database.
pub(crate) trait Database: Sized + Send + Sync + 'static {
    /// The `type` value, which is also the Cargo feature.
    const NAME: &'static str;
    const TITLE: &'static str;
    /// The URL schemes that are this type's alone.
    const SCHEMES: &'static [&'static str] = &[];
    /// Reads the type that a source declares for a column. Only a database of documents has it:
    /// its tables have no columns of their own, and may have any name.
    const COLUMN_TYPE: Option<ColumnType> = None;
    /// `None` in a build without the feature.
    const OPEN: Option<Open<Self>> = None;
    /// `None` for a type that is only read.
    const WRITE: Option<&'static Writable<Self>> = None;

    /// The keys that say where a database is, and how long pqflow waits for it if that has a
    /// limit (`shared::waits`). Their texts may hold `${NAME}`.
    const KEYS: &'static [&'static str] = &["connection"];

    /// Where a database is: a file, a server, or a text that only this type can read.
    type At: Clone + Send + Sync;

    /// Reads a `connection`. The error never quotes it.
    fn locate(connection: &str) -> std::result::Result<Self::At, String>;

    /// Reads the `KEYS` of a source, for a type that has more than a `connection`.
    fn place(settings: &Settings) -> Result<Self::At> {
        Self::locate(settings.text("connection")?).map_err(Error::msg)
    }

    /// Reads the `KEYS` of a destination.
    fn destination(settings: &Settings) -> Result<Self::At> {
        let connection = settings.optional_text("connection")?;
        let connection =
            connection.ok_or_else(|| anyhow!("needs a connection; it {PUBLISH_SHAPE}"))?;
        Self::locate(connection).map_err(Error::msg)
    }

    /// The path of the database's file, as written, if it is one.
    fn file(_: &Self::At) -> Option<&str> {
        None
    }
}

type ColumnType = fn(&str) -> std::result::Result<DataType, String>;
