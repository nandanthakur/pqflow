//! Any database that has an ODBC driver: what the config needs, its URL.
//! `read` has the code that reads a table.
//! It needs the feature `odbc`.

#[cfg(feature = "odbc")]
mod read;

use super::shared::connection::RawConnection;
#[cfg(feature = "odbc")]
use super::source::Open;
use super::Database;
use crate::util::connection_text::attributes;

pub(crate) struct Odbc;

impl Database for Odbc {
    const NAME: &'static str = "odbc";
    const TITLE: &'static str = "ODBC";
    #[cfg(feature = "odbc")]
    const OPEN: Option<Open<Self>> =
        Some(|from, opening| Box::pin(read::open(opening.name, Self::NAME, &from.table, &from.at)));

    type At = RawConnection;

    fn locate(connection: &str) -> Result<RawConnection, String> {
        check(connection)?;
        Ok(RawConnection(connection.to_string()))
    }
}

/// The error never quotes the connection string.
fn check(connection: &str) -> Result<(), String> {
    let attributes = attributes(connection).ok_or(
        "connection must be an ODBC connection string, such as \
         Driver={name};Server=host;Database=shop;UID=user;PWD=password",
    )?;
    match found_by(&attributes) {
        Some(_) => Ok(()),
        None => Err("connection must name a Driver or a DSN".into()),
    }
}

/// The driver or data source that serves the connection.
fn found_by(attributes: &[(&str, String)]) -> Option<String> {
    ["driver", "dsn"].iter().find_map(|wanted| {
        let (key, value) = attributes
            .iter()
            .find(|(key, value)| key.eq_ignore_ascii_case(wanted) && !value.is_empty())?;
        Some(format!("{key}={value}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_attributes() {
        let text = "Driver={My; Driver}} 1};UID=bob; PWD = {a=b;c} ;Empty=;Last=x y";
        let expected = [
            ("Driver", "My; Driver} 1"),
            ("UID", "bob"),
            ("PWD", "a=b;c"),
            ("Empty", ""),
            ("Last", "x y"),
        ];
        assert_eq!(
            attributes(text).unwrap(),
            expected.map(|(key, value)| (key, value.to_string()))
        );
    }

    #[test]
    fn errors_never_quote_the_connection_string() {
        for text in [
            "",
            "hunter2",
            "postgres://bob:hunter2@h/d?sslmode=require",
            "Driver={X;PWD=hunter2",
            "Driver={X}hunter2;",
            "Server=h;PWD=hunter2",
            "Driver=;PWD=hunter2",
        ] {
            let e = check(text).expect_err(text);
            assert!(!e.contains("hunter2"), "{text}: {e}");
        }
        for text in ["Driver={X};PWD=hunter2", "dsn=shop", "DRIVER=/lib/x.so;"] {
            assert!(check(text).is_ok(), "{text}");
        }
    }
}
