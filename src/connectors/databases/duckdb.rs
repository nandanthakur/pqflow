//! DuckDB: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `duckdb`.

#[cfg(feature = "duckdb")]
mod read;
#[cfg(feature = "duckdb")]
mod write;

use super::{DatabaseType, Form};
use crate::connectors::databases::destination::{file_target, WritableType};

const NAME: &str = "duckdb";

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: NAME,
    title: "DuckDB",
    form: Form::File {
        #[cfg(feature = "duckdb")]
        open: Some(|source, table, path, written| {
            Box::pin(read::open(source, table, path, written))
        }),
        #[cfg(not(feature = "duckdb"))]
        open: None,
    },
};

#[cfg(feature = "duckdb")]
pub(crate) use read::{locked, spill_directory};

pub(super) const WRITE: WritableType = WritableType {
    kind: &TYPE,
    max_name: usize::MAX,
    target: |at, table| file_target(&TYPE, at, table, "main"),
    // DuckDB's lock on the file is the process's, so it would not see a source of this project.
    alone: true,
    #[cfg(feature = "duckdb")]
    write: Some(|to, rows| {
        Box::pin(super::shared::replace::write_rows::<write::DuckDb>(
            to, rows,
        ))
    }),
    #[cfg(not(feature = "duckdb"))]
    write: None,
};
