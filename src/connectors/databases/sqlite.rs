//! SQLite: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `sqlite`.

#[cfg(feature = "sqlite")]
mod read;
#[cfg(feature = "sqlite")]
mod write;

use super::{DatabaseType, Form};
use crate::connectors::databases::destination::{file_target, WritableType};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "sqlite",
    title: "SQLite",
    form: Form::File {
        #[cfg(feature = "sqlite")]
        open: Some(|source, table, url, written| Box::pin(read::open(source, table, url, written))),
        #[cfg(not(feature = "sqlite"))]
        open: None,
    },
};

pub(super) const WRITE: WritableType = WritableType {
    kind: &TYPE,
    max_name: usize::MAX,
    target: |at, table| file_target(&TYPE, at, table, "main"),
    alone: false,
    #[cfg(feature = "sqlite")]
    write: Some(|to, rows| {
        Box::pin(super::shared::replace::write_rows::<write::Sqlite>(
            to, rows,
        ))
    }),
    #[cfg(not(feature = "sqlite"))]
    write: None,
};
