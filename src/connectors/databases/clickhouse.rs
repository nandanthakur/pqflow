//! ClickHouse: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `clickhouse`.

#[cfg(feature = "clickhouse")]
mod read;
#[cfg(feature = "clickhouse")]
mod write;

use super::destination::{database_target, Writable};
#[cfg(feature = "clickhouse")]
use super::shared::swap;
#[cfg(feature = "clickhouse")]
use super::source::Open;
use super::{Connection, Database, ServerUrl, SERVER_KEYS};

pub struct Clickhouse;

impl Database for Clickhouse {
    const NAME: &'static str = "clickhouse";
    const TITLE: &'static str = "ClickHouse";
    const SCHEMES: &'static [&'static str] = URL.schemes;
    #[cfg(feature = "clickhouse")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        let server = read::ClickHouse(from.at.clone());
        Box::pin(super::shared::server::open(
            server,
            Self::NAME,
            opening.name,
            &from.table,
            from.waits,
        ))
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        // A table's name is a file's, and the second table's is longer.
        max_name: 128,
        target: |at, table| database_target(Self::NAME, at, table),
        alone: false,
        #[cfg(feature = "clickhouse")]
        write: Some(|to, rows| Box::pin(swap::write_rows::<write::ClickHouse>(to, rows))),
        #[cfg(not(feature = "clickhouse"))]
        write: None,
        together: None,
    });

    const KEYS: &'static [&'static str] = SERVER_KEYS;
    type At = Connection;

    fn locate(connection: &str) -> Result<Connection, String> {
        Connection::parse(&URL, connection)
    }
}

pub const URL: ServerUrl = ServerUrl {
    schemes: &["clickhouse"],
    default_port: 8443,
    ssl_modes: &["disable", "verify-full"],
    // The client has the system's roots only.
    root_cert: false,
    web: false,
    cluster: false,
};

#[cfg(feature = "clickhouse")]
pub(crate) use read::{clean, client, described};
