//! Database sources: one table each, only ever read. Each kind needs the Cargo
//! feature of its name; a build without it still loads the project.
//!
//! A table on a server has no path, so it is in none of the lists of source
//! locations. Changes in a database can't be seen from outside, so a model that reads
//! one is never skipped, and `--watch` doesn't watch it.
//!
//! Tests: `tests/it/db_source_load.rs` needs no feature, `tests/it/sqlite_sources.rs` needs
//! `sqlite`, and `tests/it/server_sources.rs` needs the servers `scripts/db-test.sh`
//! uses.

#[cfg(feature = "postgres")]
mod publish;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod server;
#[cfg(feature = "sqlite")]
mod sqlite;

pub use crate::config::Connection;
#[cfg(feature = "postgres")]
pub(crate) use publish::publish;

use crate::config::Database;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
use crate::config::{DatabaseAt, DatabaseKind};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use std::path::Path;

/// What a publish wrote.
pub(crate) struct Written {
    pub rows: u64,
    /// The whole table was replaced, not only the changed rows updated.
    pub replaced: bool,
}

/// Registers the table of a database source under `name`.
pub(crate) async fn register(
    ctx: &SessionContext,
    project: &Path,
    name: &str,
    database: &Database,
) -> Result<()> {
    match (&database.kind, &database.at) {
        #[cfg(feature = "sqlite")]
        (DatabaseKind::Sqlite, DatabaseAt::File(written)) => {
            let path = project.join(written);
            sqlite::register(ctx, name, database, &path.to_string_lossy(), written).await
        }
        #[cfg(feature = "postgres")]
        (DatabaseKind::Postgres, DatabaseAt::Server(connection)) => {
            server::register(ctx, name, database, connection).await
        }
        #[cfg(feature = "mysql")]
        (DatabaseKind::Mysql, DatabaseAt::Server(connection)) => {
            server::register(ctx, name, database, connection).await
        }
        #[allow(unreachable_patterns)]
        (kind, _) => {
            // Unused in a build with none, or only some, of the features.
            let _ = (ctx, project);
            Err(DataFusionError::Plan(format!(
                "source '{name}' is a {kind} source, but this build has no {} support; \
                 rebuild with `cargo build --features {kind}`",
                kind.title(),
                kind = kind.name()
            )))
        }
    }
}

/// Without the feature `publish::check_supported` stops the run before this.
#[cfg(not(feature = "postgres"))]
pub(crate) async fn publish(
    _model: &crate::dag::Model,
    _publish: &crate::config::Publish,
    _all: datafusion::prelude::DataFrame,
    _changed: Option<datafusion::prelude::DataFrame>,
) -> anyhow::Result<Written> {
    anyhow::bail!("this build has no Postgres support")
}
