//! Cassandra, and ScyllaDB, which speaks its protocol: what the config needs, its URL.
//! `read` has the code that reads a table.
//! It needs the feature `cassandra`.

#[cfg(feature = "cassandra")]
mod read;
#[cfg(feature = "cassandra")]
mod tls;

use super::{DatabaseType, Form, ServerUrl};

pub(super) const TYPE: DatabaseType = DatabaseType {
    name: "cassandra",
    title: "Cassandra",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "cassandra")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "cassandra"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["cassandra"],
    default_port: 9042,
    ssl_modes: &["disable", "verify-ca", "verify-full"],
    root_cert: true,
    web: false,
    cluster: true,
};
