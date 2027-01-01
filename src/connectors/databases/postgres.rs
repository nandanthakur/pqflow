//! Postgres: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `postgres`.

#[cfg(feature = "postgres")]
mod read;
#[cfg(feature = "postgres")]
mod write;

use super::destination::{server_login, Together, Writable};
#[cfg(feature = "postgres")]
use super::shared::replace;
#[cfg(feature = "postgres")]
use super::source::Open;
use super::{Connection, Database, ServerUrl, SERVER_KEYS};

pub struct Postgres;

impl Database for Postgres {
    const NAME: &'static str = "postgres";
    const TITLE: &'static str = "Postgres";
    const SCHEMES: &'static [&'static str] = URL.schemes;
    #[cfg(feature = "postgres")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        let server = read::Postgres(from.at.clone());
        Box::pin(super::shared::server::open(
            server,
            Self::NAME,
            opening.name,
            &from.table,
            from.waits,
        ))
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        // Postgres silently cuts a longer one.
        max_name: 63,
        target,
        alone: false,
        #[cfg(feature = "postgres")]
        write: Some(|to, rows| Box::pin(replace::write_rows::<write::Postgres>(to, rows))),
        #[cfg(not(feature = "postgres"))]
        write: None,
        together: Some(Together {
            reaches: server_login,
            #[cfg(feature = "postgres")]
            write: Some(|to, tables| {
                Box::pin(replace::write_tables::<write::Postgres>(to, tables))
            }),
            #[cfg(not(feature = "postgres"))]
            write: None,
        }),
    });

    const KEYS: &'static [&'static str] = SERVER_KEYS;
    type At = Connection;

    fn locate(connection: &str) -> Result<Connection, String> {
        Connection::parse(&URL, connection)
    }
}

pub const URL: ServerUrl = ServerUrl {
    schemes: &["postgres", "postgresql"],
    default_port: 5432,
    ssl_modes: &["disable", "prefer", "require", "verify-ca", "verify-full"],
    root_cert: true,
    web: false,
    cluster: false,
};

/// The schema of a table that is named without one.
pub(crate) const DEFAULT_SCHEMA: &str = "public";

pub(crate) fn schema_and_table(name: &str) -> (&str, &str) {
    name.split_once('.').unwrap_or((DEFAULT_SCHEMA, name))
}

/// One table of one server, whoever logs in: the same text however its connection is written.
/// The run state holds a hash of it, so another text publishes every model again.
pub(crate) fn target(connection: &Connection, table: &str) -> String {
    format!(
        "Target {{ host: {:?}, port: {}, database: {:?}, table: {:?} }}",
        connection.host.to_ascii_lowercase(),
        connection.port,
        connection.database,
        schema_and_table(table)
    )
}

#[cfg(feature = "postgres")]
pub(crate) use read::{columns_sql, connect};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_target_keeps_the_text_that_state_files_hold() {
        let text = |url, table| target(&Connection::parse(&URL, url).unwrap(), table);
        let expected = "Target { host: \"db\", port: 5432, database: \"shop\", \
                        table: (\"public\", \"orders\") }";
        assert_eq!(text("postgres://bob:pw@DB/shop", "orders"), expected);
        assert_eq!(
            text("postgresql://al@db:5432/shop", "public.orders"),
            expected
        );
        assert_ne!(text("postgres://bob:pw@db/shop", "bi.orders"), expected);
    }
}
