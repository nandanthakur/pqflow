//! Oracle Database: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `oracle`.

#[cfg(feature = "oracle")]
mod read;
#[cfg(feature = "oracle")]
mod write;

use super::destination::{server_login, server_target, Together, Writable};
#[cfg(feature = "oracle")]
use super::shared::replace;
#[cfg(feature = "oracle")]
use super::source::Open;
use super::{Connection, Database, ServerUrl, SERVER_KEYS};

pub struct Oracle;

impl Database for Oracle {
    const NAME: &'static str = "oracle";
    const TITLE: &'static str = "Oracle";
    const SCHEMES: &'static [&'static str] = URL.schemes;
    #[cfg(feature = "oracle")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        Box::pin(read::open(
            opening.name,
            Self::NAME,
            &from.table,
            &from.at,
            from.waits,
        ))
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        max_name: 128,
        target: |at, table| server_target(Self::NAME, at, table, &at.user, str::to_ascii_uppercase),
        alone: false,
        #[cfg(feature = "oracle")]
        write: Some(|to, rows| Box::pin(replace::write_rows::<write::Oracle>(to, rows))),
        #[cfg(not(feature = "oracle"))]
        write: None,
        together: Some(Together {
            reaches: server_login,
            #[cfg(feature = "oracle")]
            write: Some(|to, tables| Box::pin(replace::write_tables::<write::Oracle>(to, tables))),
            #[cfg(not(feature = "oracle"))]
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
    schemes: &["oracle"],
    default_port: 1521,
    ssl_modes: &["disable", "verify-full"],
    root_cert: false,
    web: false,
    cluster: false,
};

#[cfg(feature = "oracle")]
pub(crate) use read::{connect, first_line, quoted, unwaited};
