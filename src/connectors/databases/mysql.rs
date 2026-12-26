//! MySQL: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `mysql`.

#[cfg(feature = "mysql")]
mod read;
#[cfg(feature = "mysql")]
mod write;

use super::{DatabaseType, Form, ServerUrl};
use crate::connectors::databases::destination::{database_target, WritableType};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "mysql",
    title: "MySQL",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "mysql")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::Mysql(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "mysql"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["mysql"],
    default_port: 3306,
    ssl_modes: &["disabled", "preferred", "required"],
    root_cert: true,
    web: false,
    cluster: false,
};

#[cfg(feature = "mysql")]
pub(crate) use read::connect;

pub(super) const WRITE: WritableType = WritableType {
    kind: &TYPE,
    max_name: 64,
    // MySQL ignores the case of names on some systems only.
    target: |at, table| database_target(&TYPE, at, table),
    alone: false,
    #[cfg(feature = "mysql")]
    write: Some(|to, rows| Box::pin(super::shared::replace::write_rows::<write::Mysql>(to, rows))),
    #[cfg(not(feature = "mysql"))]
    write: None,
};
