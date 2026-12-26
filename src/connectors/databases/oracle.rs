//! Oracle Database: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `oracle`.

#[cfg(feature = "oracle")]
mod read;
#[cfg(feature = "oracle")]
mod write;

use super::{Connection, DatabaseType, Form, ServerUrl};
use crate::connectors::databases::destination::{server_target, WritableType};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "oracle",
    title: "Oracle",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "oracle")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "oracle"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["oracle"],
    default_port: 1521,
    ssl_modes: &["disable", "verify-full"],
    root_cert: false,
    web: false,
    cluster: false,
};

#[cfg(feature = "oracle")]
pub(crate) use read::{connect, first_line, quoted};

pub(super) const WRITE: WritableType = WritableType {
    kind: &TYPE,
    max_name: 128,
    target: |at, table| {
        let schema = |connection: &Connection| connection.user.clone();
        server_target(&TYPE, at, table, schema, str::to_ascii_uppercase)
    },
    alone: false,
    #[cfg(feature = "oracle")]
    write: Some(|to, rows| {
        Box::pin(super::shared::replace::write_rows::<write::Oracle>(
            to, rows,
        ))
    }),
    #[cfg(not(feature = "oracle"))]
    write: None,
};
