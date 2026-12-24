//! Database sources: one table each, only ever read. Each kind needs the Cargo
//! feature of its name; a build without it still loads the project.

mod connection;
#[cfg(feature = "postgres")]
mod publish;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod server;
#[cfg(feature = "sqlite")]
mod sqlite;

pub use connection::{has_written_password, Connection};
#[cfg(feature = "postgres")]
pub(crate) use publish::publish;

#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
use crate::config::DatabaseKind;
use crate::config::{Database, Source};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;

/// Registers the table of a database source under `name`. `path` is the resolved
/// path of a SQLite file.
pub(crate) async fn register(
    ctx: &SessionContext,
    name: &str,
    source: &Source,
    database: &Database,
    path: &str,
) -> Result<()> {
    match (&database.kind, &database.server) {
        #[cfg(feature = "sqlite")]
        (DatabaseKind::Sqlite, _) => {
            sqlite::register(ctx, name, database, path, &source.path).await
        }
        #[cfg(feature = "postgres")]
        (DatabaseKind::Postgres, Some(connection)) => {
            server::register(ctx, name, database, connection).await
        }
        #[cfg(feature = "mysql")]
        (DatabaseKind::Mysql, Some(connection)) => {
            server::register(ctx, name, database, connection).await
        }
        #[allow(unreachable_patterns)]
        (kind, _) => {
            // Unused in a build with none, or only some, of the features.
            let _ = (ctx, source, path);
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
    _publish: &crate::publish::Publish,
    _all: datafusion::prelude::DataFrame,
    _changed: Option<datafusion::prelude::DataFrame>,
) -> anyhow::Result<crate::publish::Written> {
    anyhow::bail!("this build has no Postgres support")
}
