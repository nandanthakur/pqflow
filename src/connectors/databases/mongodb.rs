//! MongoDB: what the config needs, its URL, and what tells one table from another.
//! `read` has the code that reads a table, and `write` the code that publishes to one.
//! Both need the feature `mongodb`.

#[cfg(feature = "mongodb")]
mod read;
#[cfg(feature = "mongodb")]
mod values;
#[cfg(feature = "mongodb")]
mod write;

use super::destination::Writable;
use super::shared::connection::RawConnection;
#[cfg(feature = "mongodb")]
use super::shared::swap;
#[cfg(feature = "mongodb")]
use super::source::Open;
use super::{ColumnType, Database};
use crate::util::declared_types::column_type;

pub(crate) struct Mongodb;

impl Database for Mongodb {
    const NAME: &'static str = "mongodb";
    const TITLE: &'static str = "MongoDB";
    const SCHEMES: &'static [&'static str] = &["mongodb", "mongodb+srv"];
    const COLUMN_TYPE: Option<ColumnType> = Some(column_type);
    #[cfg(feature = "mongodb")]
    const OPEN: Option<Open<Self>> = Some(|from, opening| {
        Box::pin(read::open(
            opening.name,
            Self::NAME,
            &from.table,
            &from.at,
            &from.columns,
        ))
    });
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        // With the database's name and the second collection's, below the 255 bytes MongoDB allows.
        max_name: 128,
        target,
        alone: false,
        #[cfg(feature = "mongodb")]
        write: Some(|to, rows| Box::pin(swap::write_rows::<write::Mongo>(to, rows))),
        #[cfg(not(feature = "mongodb"))]
        write: None,
        together: None,
    });

    type At = RawConnection;

    fn locate(connection: &str) -> Result<RawConnection, String> {
        check(connection)?;
        Ok(RawConnection(connection.to_string()))
    }
}

/// Reads the shape of the URL; the client reads the options. The error never quotes it.
fn check(connection: &str) -> Result<(), String> {
    let shape = "connection must look like mongodb://user:password@host:27017/database; \
                 percent-encode special characters in the user and password";
    let (scheme, rest) = connection.split_once("://").ok_or(shape)?;
    if !["mongodb", "mongodb+srv"].contains(&scheme) {
        return Err(shape.into());
    }
    let rest = rest.split_once('?').map_or(rest, |(rest, _)| rest);
    let (servers, database) = rest.split_once('/').ok_or(shape)?;
    let hosts = match servers.split_once('@') {
        Some((login, hosts)) if !login.is_empty() => hosts,
        Some(_) => return Err(shape.into()),
        None => servers,
    };
    // A raw `/`, `?`, `#` or `@` in the password would end the wrong part.
    let misplaced = |text: &str| text.is_empty() || text.contains(['/', '@', '#', '\0']);
    if misplaced(hosts) || misplaced(database) {
        return Err(shape.into());
    }
    Ok(())
}

#[cfg(feature = "mongodb")]
pub(crate) use read::{connect, explained, Login};

/// The hosts and the database of the URL, without its login and options.
fn target(at: &RawConnection, collection: &str) -> String {
    let url = at.0.as_str();
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let rest = rest.split_once('?').map_or(rest, |(rest, _)| rest);
    let (servers, database) = rest.split_once('/').unwrap_or((rest, ""));
    let hosts = servers.split_once('@').map_or(servers, |(_, hosts)| hosts);
    let hosts = hosts.to_ascii_lowercase();
    format!("mongodb {hosts:?} {database:?} {collection:?}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_is_a_url_with_a_database() {
        for url in [
            "mongodb://h/shop",
            "mongodb://bob:p%40w@h:27017/shop?tls=false",
            "mongodb://bob@a:1,b:2,[::1]:3/shop?replicaSet=rs0",
            "mongodb+srv://bob:pw@cluster.example/shop?retryWrites=true",
        ] {
            assert_eq!(check(url), Ok(()), "{url}");
        }
        for url in [
            "hunter2",
            "mongodb://bob:hunter2@h",
            "mongodb://bob:hunter2@h/",
            "mongodb://bob:hunter2@h?tls=false",
            "mongodb://bob:hunter2/x@h/shop",
            "mongodb://bob:hunter2@x@h/shop",
            "mongodb://bob:hunter2?x@h/shop",
            "mongodb://bob:hunter2#x@h/a#b",
            "mongodb://@h/shop",
            "mongo://bob:hunter2@h/shop",
        ] {
            let e = check(url).expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
        }
    }
}
