//! Arrow Flight SQL: what the config needs, its URL.
//! `read` has the code that reads a table.
//! It needs the feature `flight_sql`.

#[cfg(feature = "flight_sql")]
mod read;

#[cfg(feature = "flight_sql")]
use super::source::Open;
use super::{Connection, Database, ServerUrl};

pub(crate) struct FlightSql;

impl Database for FlightSql {
    const NAME: &'static str = "flight_sql";
    // Without `SCHEMES`: those of its URL are the web's.
    const TITLE: &'static str = "Flight SQL";
    #[cfg(feature = "flight_sql")]
    const OPEN: Option<Open<Self>> =
        Some(|from, opening| Box::pin(read::open(opening.name, Self::NAME, &from.table, &from.at)));

    type At = Connection;

    fn locate(connection: &str) -> Result<Connection, String> {
        Connection::parse(&URL, connection)
    }
}

pub(crate) const URL: ServerUrl = ServerUrl {
    schemes: &["https", "http"],
    default_port: 443,
    ssl_modes: &[],
    root_cert: true,
    web: true,
    cluster: false,
};
