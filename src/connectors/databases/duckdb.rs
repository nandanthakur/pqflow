//! DuckDB: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `duckdb`.

#[cfg(feature = "duckdb")]
mod read;
#[cfg(feature = "duckdb")]
mod write;

use super::destination::{file_reached, file_target, Together, Writable};
use super::shared::file::File;
#[cfg(feature = "duckdb")]
use super::shared::replace;
#[cfg(feature = "duckdb")]
use super::source::Open;
use super::Database;

pub(crate) struct Duckdb;

impl Database for Duckdb {
    const NAME: &'static str = "duckdb";
    const TITLE: &'static str = "DuckDB";
    #[cfg(feature = "duckdb")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        Box::pin(async move {
            let path = from.at.path(opening.project);
            read::open(
                opening.name,
                &from.table,
                &path.to_string_lossy(),
                from.at.written(),
            )
            .await
        })
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        max_name: usize::MAX,
        target: |at, table| file_target(Self::NAME, at, table, "main"),
        // DuckDB's lock on the file is the process's, so it would not see a source of this project.
        alone: true,
        #[cfg(feature = "duckdb")]
        write: Some(|to, rows| Box::pin(replace::write_rows::<write::DuckDb>(to, rows))),
        #[cfg(not(feature = "duckdb"))]
        write: None,
        together: Some(Together {
            reaches: file_reached,
            #[cfg(feature = "duckdb")]
            write: Some(|to, tables| Box::pin(replace::write_tables::<write::DuckDb>(to, tables))),
            #[cfg(not(feature = "duckdb"))]
            write: None,
        }),
    });

    type At = File;

    fn locate(connection: &str) -> Result<File, String> {
        File::parse(connection)
    }

    fn file(at: &File) -> Option<&str> {
        Some(at.written())
    }
}

#[cfg(feature = "duckdb")]
pub(crate) use read::{locked, spill_directory};
