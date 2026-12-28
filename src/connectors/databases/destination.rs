//! A type of database as a type of destination: what `publish` sets for a table of one. The
//! settings are read in every build; writing needs the Cargo feature of the type, as reading
//! does.
//!
//! A type that can be written has a `WRITE`: how the connection's table is told from any other,
//! and what its `write` module implements, `replace::Writer`, or `swap::Swapper` when the database
//! can't replace a table's rows in one transaction. `shared::replace` has what all of them share,
//! such as which tables pqflow may write to.
//!
//! Tests: `tests/it/publish.rs` (Postgres, and what needs no database), `publish_databases.rs`.

use crate::connectors::databases::shared::file::File;
use crate::connectors::databases::{Connection, Database};
use crate::project::config::PUBLISH_SHAPE;
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::util::errors::ErrorKind;
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Error, Result};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

/// How a type of database is published to.
pub(crate) struct Writable<D: Database> {
    /// The longest name of a table or a column.
    pub(super) max_name: usize,
    /// One table of one database, whoever logs in: the same text however its connection is
    /// written.
    pub(super) target: fn(&D::At, &str) -> String,
    /// Whether the database is a file that nothing else in the process may have open.
    pub(super) alone: bool,
    /// `None` in a build without the feature.
    pub(super) write: Option<Write<D>>,
}

type Write<D> = for<'a> fn(&'a DatabaseTable<D>, Rows<'a>) -> BoxFuture<'a, Result<Written>>;

/// The type of destination that publishes to a type of database.
pub(crate) struct PublishesTo<D: Database>(pub(super) &'static Writable<D>);

pub(crate) struct DatabaseTable<D: Database> {
    pub(super) how: &'static Writable<D>,
    /// As written, with or without a schema.
    pub(super) table: String,
    pub(super) at: D::At,
}

/// The `target` of a table on a server. `schema` is that of a table named without one, and `fold`
/// makes the names one that the server takes for the same.
pub(super) fn server_target(
    kind: &str,
    connection: &Connection,
    table: &str,
    schema: &str,
    fold: fn(&str) -> String,
) -> String {
    let (host, port) = (connection.host.to_ascii_lowercase(), connection.port);
    let table = match table.contains('.') {
        true => table.to_string(),
        false => format!("{schema}.{table}"),
    };
    let (database, table) = (&connection.database, fold(&table));
    format!("{kind} {host:?} {port} {database:?} {table:?}")
}

/// The `target` of a table on a server whose schemas are its databases: the login may be to
/// another one than the table's.
pub(super) fn database_target(kind: &str, connection: &Connection, table: &str) -> String {
    let (host, port) = (connection.host.to_ascii_lowercase(), connection.port);
    let database = connection.database.as_str();
    let (database, table) = table.split_once('.').unwrap_or((database, table));
    format!("{kind} {host:?} {port} {database:?} {table:?}")
}

/// The `target` of a table in a file. These databases ignore the case of names.
pub(super) fn file_target(kind: &str, file: &File, table: &str, schema: &str) -> String {
    let path: PathBuf = Path::new(file.written())
        .components()
        .filter(|part| *part != Component::CurDir)
        .collect();
    let table = match table.contains('.') {
        true => table.to_string(),
        false => format!("{schema}.{table}"),
    };
    let table = table.to_ascii_lowercase();
    format!("{kind} {:?} {table:?}", path.display().to_string())
}

impl<D: Database> DestinationType for PublishesTo<D> {
    fn name(&self) -> &str {
        D::NAME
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
        let max_name = self.0.max_name;
        if !is_table_name(table) || table.split('.').any(|part| part.len() > max_name) {
            bail!(
                "table \"{table}\" must be an identifier (letters, digits and _, not starting \
                 with a digit, at most {max_name} characters), optionally prefixed with one \
                 schema name and a dot"
            );
        }
        let at = D::locate(text("connection")?).map_err(Error::msg)?;
        Ok(Arc::new(DatabaseTable::<D> {
            how: self.0,
            table: table.to_string(),
            at,
        }))
    }
}

impl<D: Database> DatabaseTable<D> {
    fn write(&self) -> Result<Write<D>> {
        let (name, title) = (D::NAME, D::TITLE);
        self.how.write.ok_or_else(|| {
            ErrorKind::MissingFeature.error(anyhow!(
                "this build has no {title} support; rebuild with `cargo build --features {name}`"
            ))
        })
    }
}

impl<D: Database> Destination for DatabaseTable<D> {
    fn table(&self) -> &str {
        &self.table
    }

    fn target(&self) -> String {
        (self.how.target)(&self.at, &self.table)
    }

    fn alone_in(&self) -> Option<&str> {
        D::file(&self.at).filter(|_| self.how.alone)
    }

    fn deletes(&self) -> bool {
        true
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::databases::{
        clickhouse::Clickhouse, duckdb::Duckdb, mongodb::Mongodb, mssql::Mssql, mysql::Mysql,
        oracle::Oracle, sqlite::Sqlite,
    };

    fn text<D: Database>(connection: &str, table: &str) -> String {
        (D::WRITE.unwrap().target)(&D::locate(connection).unwrap(), table)
    }

    /// The state file holds a hash of a destination's target, so another text publishes every
    /// model again. That of Postgres is pinned in its own module.
    #[test]
    fn the_targets_keep_the_texts_that_state_files_hold() {
        type Text = fn(&str, &str) -> String;
        for (text, connections, table, expected) in [
            (
                text::<Mysql> as Text,
                ["mysql://bob:pw@DB/shop", "mysql://al@db:3306/shop"],
                "Orders",
                r#"mysql "db" 3306 "shop" "Orders""#,
            ),
            (
                text::<Mysql>,
                ["mysql://bob:pw@db/shop", "mysql://bob:pw@db/other"],
                "bi.orders",
                r#"mysql "db" 3306 "bi" "orders""#,
            ),
            (
                text::<Sqlite>,
                ["./out/shop.db", "out/shop.db"],
                "Orders",
                r#"sqlite "out/shop.db" "main.orders""#,
            ),
            (
                text::<Duckdb>,
                ["./out/shop.duckdb", "out/shop.duckdb"],
                "bi.orders",
                r#"duckdb "out/shop.duckdb" "bi.orders""#,
            ),
            (
                text::<Clickhouse>,
                [
                    "clickhouse://bob:pw@DB/shop",
                    "clickhouse://al:pw@db:8443/shop",
                ],
                "Orders",
                r#"clickhouse "db" 8443 "shop" "Orders""#,
            ),
            (
                text::<Mssql>,
                ["mssql://bob:pw@DB/shop", "mssql://al:pw@db:1433/shop"],
                "Orders",
                r#"mssql "db" 1433 "shop" "dbo.orders""#,
            ),
            (
                text::<Oracle>,
                ["oracle://bob:pw@DB/shop", "oracle://bob:other@db:1521/shop"],
                "orders",
                r#"oracle "db" 1521 "shop" "BOB.ORDERS""#,
            ),
            (
                text::<Mongodb>,
                [
                    "mongodb://bob:pw@DB:27017/shop?tls=true",
                    "mongodb://db:27017/shop",
                ],
                "Orders",
                r#"mongodb "db:27017" "shop" "Orders""#,
            ),
        ] {
            for connection in connections {
                assert_eq!(text(connection, table), expected);
            }
        }
    }
}
