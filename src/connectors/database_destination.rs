//! Publishing to a table of a database. The settings are read in every build; writing needs the
//! Cargo feature of the database's type, as reading it does.
//!
//! A type that can be written is one file here and its line in `TYPES`. The file says how the
//! connection's table is told from any other, and implements `table::Writer`, or `swap::Swapper`
//! when the database can't replace a table's rows in one transaction. `table` has what all of them
//! share, such as which tables pqflow may write to.
//!
//! Tests: `tests/it/publish.rs` (Postgres, and what needs no database), `publish_databases.rs`.

mod clickhouse;
mod duckdb;
mod mongodb;
mod mssql;
mod mysql;
mod oracle;
mod postgres;
mod sqlite;
#[cfg(any(feature = "clickhouse", feature = "mongodb"))]
mod swap;
#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "sqlite",
    feature = "duckdb",
    feature = "mssql",
    feature = "oracle",
    feature = "clickhouse",
    feature = "mongodb"
))]
#[cfg_attr(
    not(any(
        feature = "postgres",
        feature = "mysql",
        feature = "sqlite",
        feature = "duckdb",
        feature = "mssql",
        feature = "oracle"
    )),
    allow(dead_code)
)]
mod table;

use crate::connectors::database::{Connection, Database, DatabaseAt, DatabaseType};
use crate::project::config::PUBLISH_SHAPE;
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Error, Result};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

/// Every type, in the order messages list them.
pub(crate) static TYPES: [&WritableType; 8] = [
    &postgres::TYPE,
    &mysql::TYPE,
    &sqlite::TYPE,
    &duckdb::TYPE,
    &clickhouse::TYPE,
    &mssql::TYPE,
    &oracle::TYPE,
    &mongodb::TYPE,
];

pub(crate) struct WritableType {
    kind: &'static DatabaseType,
    /// The longest name of a table or a column.
    max_name: usize,
    /// One table of one database, whoever logs in: the same text however its connection is
    /// written.
    target: fn(&DatabaseAt, &str) -> String,
    /// Whether the database is a file that nothing else in the process may have open.
    alone: bool,
    /// `None` in a build without the feature.
    write: Option<Write>,
}

type Write = for<'a> fn(&'a DatabaseTable, Rows<'a>) -> BoxFuture<'a, Result<Written>>;

/// The `target` of a destination that is the table this source reads.
pub(crate) fn target(source: &Database) -> Option<String> {
    let kind = TYPES.into_iter().find(|t| t.kind == source.kind)?;
    Some((kind.target)(&source.at, &source.table))
}

/// The `target` of a table on a server. `schema` is that of a table named without one, and `fold`
/// makes the names one that the server takes for the same.
fn server_target(
    kind: &DatabaseType,
    at: &DatabaseAt,
    table: &str,
    schema: impl Fn(&Connection) -> String,
    fold: fn(&str) -> String,
) -> String {
    let DatabaseAt::Server(connection) = at else {
        unreachable!("{} is a server", kind.title);
    };
    let (host, port) = (connection.host.to_ascii_lowercase(), connection.port);
    let table = match table.contains('.') {
        true => table.to_string(),
        false => format!("{}.{table}", schema(connection)),
    };
    let (database, table) = (&connection.database, fold(&table));
    format!("{} {host:?} {port} {database:?} {table:?}", kind.name)
}

/// The `target` of a table on a server whose schemas are its databases: the login may be to
/// another one than the table's.
fn database_target(kind: &DatabaseType, at: &DatabaseAt, table: &str) -> String {
    let DatabaseAt::Server(connection) = at else {
        unreachable!("{} is a server", kind.title);
    };
    let (host, port) = (connection.host.to_ascii_lowercase(), connection.port);
    let database = connection.database.as_str();
    let (database, table) = table.split_once('.').unwrap_or((database, table));
    format!("{} {host:?} {port} {database:?} {table:?}", kind.name)
}

/// The `target` of a table in a file. These databases ignore the case of names.
fn file_target(kind: &DatabaseType, at: &DatabaseAt, table: &str, schema: &str) -> String {
    let path: PathBuf = Path::new(file(at))
        .components()
        .filter(|part| *part != Component::CurDir)
        .collect();
    let table = match table.contains('.') {
        true => table.to_string(),
        false => format!("{schema}.{table}"),
    };
    let table = table.to_ascii_lowercase();
    format!("{} {:?} {table:?}", kind.name, path.display().to_string())
}

/// The path of the database's file, as written.
fn file(at: &DatabaseAt) -> &str {
    match at {
        DatabaseAt::File(path) => path,
        _ => unreachable!("the type's databases are files"),
    }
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
    /// The path of the database's file.
    #[cfg(any(feature = "sqlite", feature = "duckdb"))]
    fn path(&self, project: &Path) -> PathBuf {
        project.join(file(&self.at))
    }

    /// The connection to the database's server.
    #[cfg(any(
        feature = "postgres",
        feature = "mysql",
        feature = "mssql",
        feature = "oracle",
        feature = "clickhouse"
    ))]
    fn server(&self) -> &Connection {
        match &self.at {
            DatabaseAt::Server(connection) => connection,
            _ => unreachable!("the type's databases are servers"),
        }
    }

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

    fn alone_in(&self) -> Option<&str> {
        self.kind.alone.then(|| file(&self.at))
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

/// An error about a file without its path, which a connection hides like any other.
#[cfg(any(feature = "sqlite", feature = "duckdb"))]
fn clean_file(to: &DatabaseTable, project: &Path, error: &str) -> String {
    let path = to.path(project);
    let mut paths = vec![path.display().to_string(), file(&to.at).to_string()];
    // The database may print the path it resolved itself.
    paths.extend(std::fs::canonicalize(&path).map(|p| p.display().to_string()));
    paths.sort_by_key(|p| std::cmp::Reverse(p.len()));
    paths
        .iter()
        .fold(error.to_string(), |text, path| text.replace(path, "(file)"))
}
