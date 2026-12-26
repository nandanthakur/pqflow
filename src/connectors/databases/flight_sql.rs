//! Arrow Flight SQL: what the config needs, its URL.
//! `read` has the code that reads a table.
//! It needs the feature `flight_sql`.

#[cfg(feature = "flight_sql")]
mod read;

use super::{DatabaseType, Form, ServerUrl};

pub(super) const TYPE: DatabaseType = DatabaseType {
    name: "flight_sql",
    title: "Flight SQL",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "flight_sql")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "flight_sql"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["https", "http"],
    default_port: 443,
    ssl_modes: &[],
    root_cert: true,
    web: true,
    cluster: false,
};
