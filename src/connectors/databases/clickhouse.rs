//! ClickHouse: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `clickhouse`.

#[cfg(feature = "clickhouse")]
mod read;
#[cfg(feature = "clickhouse")]
mod write;

use super::{DatabaseType, Form, ServerUrl};
use crate::connectors::databases::destination::{database_target, WritableType};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "clickhouse",
    title: "ClickHouse",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "clickhouse")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::ClickHouse(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "clickhouse"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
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

pub(super) const WRITE: WritableType = WritableType {
    kind: &TYPE,
    // A table's name is a file's, and the second table's is longer.
    max_name: 128,
    target: |at, table| database_target(&TYPE, at, table),
    alone: false,
    #[cfg(feature = "clickhouse")]
    write: Some(|to, rows| {
        Box::pin(super::shared::swap::write_rows::<write::ClickHouse>(
            to, rows,
        ))
    }),
    #[cfg(not(feature = "clickhouse"))]
    write: None,
};
