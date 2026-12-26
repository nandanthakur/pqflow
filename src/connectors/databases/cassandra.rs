//! Cassandra, and ScyllaDB, which speaks its protocol: what the config needs, its URL.
//! `read` has the code that reads a table.
//! It needs the feature `cassandra`.

#[cfg(feature = "cassandra")]
mod read;
#[cfg(feature = "cassandra")]
mod tls;

#[cfg(feature = "cassandra")]
use super::source::Open;
use super::{Connection, Database, ServerUrl};

pub(crate) struct Cassandra;

impl Database for Cassandra {
    const NAME: &'static str = "cassandra";
    const TITLE: &'static str = "Cassandra";
    const SCHEMES: &'static [&'static str] = URL.schemes;
    #[cfg(feature = "cassandra")]
    const OPEN: Option<Open<Self>> =
        Some(|from, opening| Box::pin(read::open(opening.name, Self::NAME, &from.table, &from.at)));

    type At = Connection;

    fn locate(connection: &str) -> Result<Connection, String> {
        Connection::parse(&URL, connection)
    }
}

pub(crate) const URL: ServerUrl = ServerUrl {
    schemes: &["cassandra"],
    default_port: 9042,
    ssl_modes: &["disable", "verify-ca", "verify-full"],
    root_cert: true,
    web: false,
    cluster: true,
};
