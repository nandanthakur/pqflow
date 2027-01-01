//! MySQL: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `mysql`.

#[cfg(feature = "mysql")]
mod read;
#[cfg(feature = "mysql")]
mod write;

use super::destination::{database_target, server_login, Together, Writable};
#[cfg(feature = "mysql")]
use super::shared::replace;
#[cfg(feature = "mysql")]
use super::source::Open;
use super::{Connection, Database, ServerUrl, SERVER_KEYS};

pub struct Mysql;

impl Database for Mysql {
    const NAME: &'static str = "mysql";
    const TITLE: &'static str = "MySQL";
    const SCHEMES: &'static [&'static str] = URL.schemes;
    #[cfg(feature = "mysql")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        let server = read::Mysql(from.at.clone());
        Box::pin(super::shared::server::open(
            server,
            Self::NAME,
            opening.name,
            &from.table,
            from.waits,
        ))
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        max_name: 64,
        // MySQL ignores the case of names on some systems only.
        target: |at, table| database_target(Self::NAME, at, table),
        alone: false,
        #[cfg(feature = "mysql")]
        write: Some(|to, rows| Box::pin(replace::write_rows::<write::Mysql>(to, rows))),
        #[cfg(not(feature = "mysql"))]
        write: None,
        together: Some(Together {
            reaches: server_login,
            #[cfg(feature = "mysql")]
            write: Some(|to, tables| Box::pin(replace::write_tables::<write::Mysql>(to, tables))),
            #[cfg(not(feature = "mysql"))]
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
    schemes: &["mysql"],
    default_port: 3306,
    ssl_modes: &["disabled", "preferred", "required"],
    root_cert: true,
    web: false,
    cluster: false,
};

#[cfg(feature = "mysql")]
pub(crate) use read::connect;
