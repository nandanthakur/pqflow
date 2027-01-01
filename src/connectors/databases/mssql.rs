//! SQL Server: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `mssql`.

#[cfg(feature = "mssql")]
mod read;
#[cfg(feature = "mssql")]
mod write;

use super::destination::{server_login, server_target, Together, Writable};
#[cfg(feature = "mssql")]
use super::shared::replace;
#[cfg(feature = "mssql")]
use super::source::Open;
use super::{Connection, Database, ServerUrl, SERVER_KEYS};

pub struct Mssql;

impl Database for Mssql {
    const NAME: &'static str = "mssql";
    const TITLE: &'static str = "SQL Server";
    const SCHEMES: &'static [&'static str] = URL.schemes;
    #[cfg(feature = "mssql")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        let server = read::Mssql(from.at.clone());
        Box::pin(super::shared::server::open(
            server,
            Self::NAME,
            opening.name,
            &from.table,
            from.waits,
        ))
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        max_name: 128,
        target: |at, table| server_target(Self::NAME, at, table, "dbo", str::to_ascii_lowercase),
        alone: false,
        #[cfg(feature = "mssql")]
        write: Some(|to, rows| Box::pin(replace::write_rows::<write::Mssql>(to, rows))),
        #[cfg(not(feature = "mssql"))]
        write: None,
        together: Some(Together {
            reaches: server_login,
            #[cfg(feature = "mssql")]
            write: Some(|to, tables| Box::pin(replace::write_tables::<write::Mssql>(to, tables))),
            #[cfg(not(feature = "mssql"))]
            write: None,
        }),
    });

    const KEYS: &'static [&'static str] = SERVER_KEYS;
    type At = Connection;

    fn locate(connection: &str) -> Result<Connection, String> {
        Connection::parse(&URL, connection)
    }
}

pub const URL: ServerUrl = ServerUrl {
    schemes: &["mssql"],
    default_port: 1433,
    ssl_modes: &["disable", "require", "verify-full"],
    root_cert: true,
    web: false,
    cluster: false,
};

#[cfg(feature = "mssql")]
pub(crate) use read::connect;
