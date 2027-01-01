//! A type of database as a type of destination: what `publish` sets for a table of one. The
//! settings are read in every build; writing needs the Cargo feature of the type, as reading
//! does.
//!
//! A type that can be written has a `WRITE`: how the connection's table is told from any other,
//! and what its `write` module implements, `replace::Writer`, or `swap::Swapper` when the database
//! can't replace a table's rows in one transaction. `shared::replace` has what all of them share,
//! such as which tables pqflow may write to.
//!
//! Tests: `tests/it/publish.rs` (Postgres, and what needs no database), `publish_databases.rs`,
//! `publish_adbc.rs`.

use crate::connectors::databases::shared::file::File;
use crate::connectors::databases::shared::waits::Waits;
use crate::connectors::databases::{Connection, Database};
use crate::project::config::PUBLISH_SHAPE;
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::util::errors::ErrorKind;
use crate::util::sql::is_table_name;
use anyhow::{anyhow, bail, Result};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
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
    pub(super) write: Option<Writes<D>>,
    /// `None` when the database can't write several tables in one transaction.
    pub(super) together: Option<Together<D>>,
}

type Write<D> = for<'a> fn(&'a DatabaseTable<D>, Rows<'a>) -> BoxFuture<'a, Result<Written>>;
type Drop<D> = for<'a> fn(&'a DatabaseTable<D>, &'a Path, &'a str) -> BoxFuture<'a, Result<bool>>;
type WriteAll<D> = for<'a> fn(
    &'a DatabaseTable<D>,
    Vec<(&'a str, Rows<'a>)>,
) -> BoxFuture<'a, Result<Vec<Written>>>;

/// What a type of database does with one table. `replace::writes` and `swap::writes` make it.
pub(crate) struct Writes<D: Database> {
    pub(super) rows: Write<D>,
    /// Drop the table if it is there and marked for the model that is given, and say whether it
    /// was there.
    pub(super) drop: Drop<D>,
}

/// How several tables are written in one transaction.
pub(crate) struct Together<D: Database> {
    /// The same text for what one connection reaches, with nothing of the login in it.
    pub(super) reaches: fn(&D::At) -> String,
    /// `None` in a build without the feature.
    pub(super) write: Option<WriteAll<D>>,
}

/// The type of destination that publishes to a type of database.
pub(crate) struct PublishesTo<D: Database>(pub(super) &'static Writable<D>);

pub(crate) struct DatabaseTable<D: Database> {
    pub(super) how: &'static Writable<D>,
    /// As written, with or without a schema.
    pub(super) table: String,
    pub(super) at: D::At,
    #[cfg_attr(
        not(any(
            feature = "postgres",
            feature = "mysql",
            feature = "clickhouse",
            feature = "mssql",
            feature = "oracle"
        )),
        allow(dead_code)
    )]
    pub(super) waits: Waits,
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

/// What a connection to a server reaches: another login may not have the rights of the first, so
/// it counts as another place. The text is only compared, and never printed.
pub(super) fn server_login(connection: &Connection) -> String {
    let mut hasher = DefaultHasher::new();
    connection.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// What a connection to a file reaches.
pub(super) fn file_reached(file: &File) -> String {
    file_target("", file, "", "")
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
        D::KEYS
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        let is_known = |key: &str| key == "table" || D::KEYS.contains(&key);
        if let Some(key) = settings.keys().find(|key| !is_known(key)) {
            bail!("unknown key '{key}'; it {PUBLISH_SHAPE}");
        }
        let table = settings.optional_text("table")?;
        let table = table.ok_or_else(|| anyhow!("needs a table; it {PUBLISH_SHAPE}"))?;
        let max_name = self.0.max_name;
        if !is_table_name(table) || table.split('.').any(|part| part.len() > max_name) {
            bail!(
                "table \"{table}\" must be an identifier (letters, digits and _, not starting \
                 with a digit, at most {max_name} characters), optionally prefixed with one \
                 schema name and a dot"
            );
        }
        let at = D::destination(settings)?;
        Ok(Arc::new(DatabaseTable::<D> {
            how: self.0,
            table: table.to_string(),
            at,
            waits: Waits::read(settings, D::KEYS)?,
        }))
    }
}

impl<D: Database> DatabaseTable<D> {
    fn writes(&self) -> Result<&'static Writes<D>> {
        let (name, title) = (D::NAME, D::TITLE);
        self.how.write.as_ref().ok_or_else(|| {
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
        self.writes().map(|_| ())
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        match self.writes() {
            Ok(writes) => (writes.rows)(self, rows),
            Err(error) => Box::pin(async { Err(error) }),
        }
    }

    fn target_of(&self, table: &str) -> Option<String> {
        Some((self.how.target)(&self.at, table))
    }

    fn drop_table<'a>(
        &'a self,
        project: &'a Path,
        table: &'a str,
        model: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let writes = self.writes()?;
            // It goes into SQL, and comes from a file that anybody can edit.
            if !is_table_name(table) {
                bail!("\"{table}\" is no name of a table");
            }
            let other = Self {
                how: self.how,
                table: table.to_string(),
                at: self.at.clone(),
                waits: self.waits,
            };
            (writes.drop)(&other, project, model).await
        })
    }

    fn transaction(&self) -> Option<String> {
        let together = self.how.together.as_ref()?;
        Some(format!("{} {}", D::NAME, (together.reaches)(&self.at)))
    }

    fn write_together<'a>(
        &'a self,
        tables: Vec<(&'a str, Rows<'a>)>,
    ) -> BoxFuture<'a, Result<Vec<Written>>> {
        match self.how.together.as_ref().and_then(|t| t.write) {
            Some(write) => write(self, tables),
            None => Box::pin(async { bail!("it can't write several tables in one transaction") }),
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
