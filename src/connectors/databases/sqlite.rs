//! SQLite: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `sqlite`.

#[cfg(feature = "sqlite")]
mod read;
#[cfg(feature = "sqlite")]
mod write;

use super::destination::{file_reached, file_target, Together, Writable};
use super::shared::file::File;
#[cfg(feature = "sqlite")]
use super::shared::replace;
#[cfg(feature = "sqlite")]
use super::source::Open;
use super::Database;

pub(crate) struct Sqlite;

impl Database for Sqlite {
    const NAME: &'static str = "sqlite";
    const TITLE: &'static str = "SQLite";
    #[cfg(feature = "sqlite")]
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
        alone: false,
        #[cfg(feature = "sqlite")]
        write: Some(|to, rows| Box::pin(replace::write_rows::<write::Sqlite>(to, rows))),
        #[cfg(not(feature = "sqlite"))]
        write: None,
        together: Some(Together {
            reaches: file_reached,
            #[cfg(feature = "sqlite")]
            write: Some(|to, tables| Box::pin(replace::write_tables::<write::Sqlite>(to, tables))),
            #[cfg(not(feature = "sqlite"))]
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
