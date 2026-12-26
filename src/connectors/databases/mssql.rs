//! SQL Server: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `mssql`.

#[cfg(feature = "mssql")]
mod read;
#[cfg(feature = "mssql")]
mod write;

use super::{Connection, DatabaseType, Form, ServerUrl};
use crate::connectors::databases::destination::{server_target, WritableType};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "mssql",
    title: "SQL Server",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "mssql")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::Mssql(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "mssql"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["mssql"],
    default_port: 1433,
    ssl_modes: &["disable", "require", "verify-full"],
    root_cert: true,
    web: false,
    cluster: false,
};

#[cfg(feature = "mssql")]
pub(crate) use read::connect;

pub(super) const WRITE: WritableType = WritableType {
    kind: &TYPE,
    max_name: 128,
    target: |at, table| {
        let schema = |_: &Connection| "dbo".to_string();
        server_target(&TYPE, at, table, schema, str::to_ascii_lowercase)
    },
    alone: false,
    #[cfg(feature = "mssql")]
    write: Some(|to, rows| Box::pin(super::shared::replace::write_rows::<write::Mssql>(to, rows))),
    #[cfg(not(feature = "mssql"))]
    write: None,
};
