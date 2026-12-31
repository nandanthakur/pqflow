//! Any database that has an ADBC driver, Arrow's own interface to a database: which driver, and
//! the texts that it takes. `read` has the code that reads a table, `write` the code that publishes to one, and
//! `hidden` keeps those texts out of errors. They need the feature `adbc`. `dialect` has what publishing
//! knows about each database.

mod dialect;
#[cfg(feature = "adbc")]
mod hidden;
#[cfg(feature = "adbc")]
mod read;
#[cfg(feature = "adbc")]
mod write;

use super::destination::Writable;
#[cfg(feature = "adbc")]
use super::shared::swap;
#[cfg(feature = "adbc")]
use super::source::Open;
use super::Database;
use crate::project::connector::Settings;
use anyhow::{anyhow, bail, Error, Result};
use dialect::{dialect, Dialect, Home};
use std::collections::BTreeMap;
use std::path::Path;

/// The driver's option that `connection` sets.
const URI: &str = "uri";
/// The option that names a file with more options, and the URL that does.
const PROFILE: &str = "profile";
/// The longest name of a table or a column in any of the databases: PostgreSQL silently cuts a longer one.
const MAX_NAME: usize = 63;

pub(crate) struct Adbc;

/// A driver, and what it needs to reach the database. It has no `Debug`, so that nothing prints it.
#[cfg_attr(not(feature = "adbc"), allow(dead_code))]
pub(crate) struct Driver {
    /// A name, or the absolute path of a library.
    name: String,
    /// `connection` as the option `uri`, and `options`. Any of them may be a password.
    options: BTreeMap<String, String>,
    /// `None` for a source.
    home: Option<(&'static Dialect, Home)>,
}

impl Database for Adbc {
    const NAME: &'static str = "adbc";
    const TITLE: &'static str = "ADBC";
    const KEYS: &'static [&'static str] = &["driver", "connection", "options"];
    #[cfg(feature = "adbc")]
    const OPEN: Option<Open<Self>> =
        Some(|from, opening| Box::pin(read::open(opening.name, Self::NAME, &from.table, &from.at)));
    const WRITE: Option<&'static Writable<Self>> = Some(&Writable {
        max_name: MAX_NAME,
        target,
        alone: false,
        #[cfg(feature = "adbc")]
        write: Some(|to, rows| Box::pin(swap::write_rows::<write::Publisher>(to, rows))),
        #[cfg(not(feature = "adbc"))]
        write: None,
        together: None,
    });

    type At = Driver;

    fn locate(_: &str) -> std::result::Result<Driver, String> {
        Err("a connection doesn't say which driver it is for".into())
    }

    fn place(settings: &Settings) -> Result<Driver> {
        settings.only(&["driver", "connection", "options", "table"])?;
        let name = settings.text("driver")?;
        if !is_driver(name) {
            bail!(
                "driver must be the name of an installed ADBC driver, such as \"snowflake\", or \
                 the absolute path of its library"
            );
        }
        if name.to_ascii_lowercase().contains("sqlite") {
            bail!(
                "SQLite's ADBC driver guesses the types of the columns from the first rows, which \
                 can change values; use type = \"sqlite\""
            );
        }
        let mut options = options(settings)?;
        if let Some(connection) = settings.optional_text("connection")? {
            if options.contains_key(URI) {
                bail!("connection sets the driver's option uri, which options sets too");
            }
            options.insert(URI.into(), connection.into());
        }
        if options.is_empty() {
            bail!("it needs a connection or options");
        }
        let profile = |uri: &String| {
            let scheme = uri.split_once("://").map(|(scheme, _)| scheme);
            scheme.is_some_and(|scheme| scheme.eq_ignore_ascii_case(PROFILE))
        };
        if options.contains_key(PROFILE) || options.get(URI).is_some_and(profile) {
            bail!(
                "a connection profile is not supported, as it takes settings from a file that \
                 the project doesn't name; write them in options"
            );
        }
        Ok(Driver {
            name: name.to_string(),
            options,
            home: None,
        })
    }

    fn destination(settings: &Settings) -> Result<Driver> {
        let driver = Self::place(settings)?;
        let dialect = dialect(&driver.name).map_err(Error::msg)?;
        let home = (dialect.home)(&driver.options).map_err(Error::msg)?;
        Ok(Driver {
            home: Some((dialect, home)),
            ..driver
        })
    }
}

/// The run state holds a hash of it, so another text publishes every model again.
fn target(at: &Driver, table: &str) -> String {
    let Some((dialect, home)) = &at.home else {
        return String::new();
    };
    let (schema, table) = table.split_once('.').unwrap_or((&home.schema, table));
    let (schema, table) = ((dialect.stored)(schema), (dialect.stored)(table));
    format!("adbc {} {} {schema:?} {table:?}", dialect.name, home.server)
}

fn is_driver(name: &str) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    Path::new(name).is_absolute() || (!name.is_empty() && name.chars().all(plain))
}

/// The errors never quote a value.
fn options(settings: &Settings) -> Result<BTreeMap<String, String>> {
    let Some(options) = settings.value("options") else {
        return Ok(BTreeMap::new());
    };
    let options = options
        .as_table()
        .ok_or_else(|| anyhow!("options must be a table, got {}", options.type_str()))?;
    options
        .iter()
        .map(|(key, value)| match value {
            toml::Value::String(text) => Ok((key.clone(), text.clone())),
            toml::Value::Table(_) => Err(anyhow!(
                "the option \"{key}\" must be a string, got table; put a key with dots in quotes"
            )),
            other => Err(anyhow!(
                "the option \"{key}\" must be a string, got {}",
                other.type_str()
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(text: &str) -> Result<Driver> {
        Adbc::place(&Settings::from_toml("an adbc source", text).unwrap())
    }

    #[test]
    fn connection_is_the_option_uri() {
        let at = place(
            "driver = \"snowflake\"\nconnection = \"bob@shop\"\ntable = \"t\"\n\
             options = { \"adbc.snowflake.sql.warehouse\" = \"small\" }",
        )
        .unwrap();
        let options: Vec<_> = at.options.iter().map(|(k, v)| (&k[..], &v[..])).collect();
        assert_eq!(at.name, "snowflake");
        assert_eq!(
            options,
            [
                ("adbc.snowflake.sql.warehouse", "small"),
                ("uri", "bob@shop")
            ]
        );
    }

    #[test]
    fn a_target_is_the_same_however_the_connection_is_written() {
        let text = |connection: &str, table| {
            let settings =
                format!("driver = \"postgresql\"\nconnection = \"{connection}\"\ntable = \"t\"");
            let settings = Settings::from_toml("a destination", &settings).unwrap();
            target(&Adbc::destination(&settings).unwrap(), table)
        };
        let expected = r#"adbc postgresql "db" 5432 "shop" "public" "Orders""#;
        assert_eq!(text("postgres://bob:pw@DB/shop", "Orders"), expected);
        assert_eq!(
            text("postgresql://al@db:5432/shop", "public.Orders"),
            expected
        );
    }

    #[test]
    fn errors_say_what_is_wrong_and_never_quote_a_value() {
        for (settings, expected) in [
            ("connection = \"hunter2\"", "needs a driver"),
            ("driver = \"d\"", "a connection or options"),
            (
                "driver = \"adbc_driver_sqlite\"\nconnection = \"hunter2\"",
                "type = \"sqlite\"",
            ),
            ("driver = \"d\"\noptions = {}", "a connection or options"),
            (
                "driver = \"lib/x.so\"\nconnection = \"hunter2\"",
                "absolute path",
            ),
            ("driver = \"\"\nconnection = \"hunter2\"", "absolute path"),
            (
                "driver = \"d\"\nconnection = \"Profile://hunter2\"",
                "profile",
            ),
            (
                "driver = \"d\"\noptions = { profile = \"hunter2\" }",
                "profile",
            ),
            (
                "driver = \"d\"\noptions = { uri = \"profile://hunter2\" }",
                "profile",
            ),
            (
                "driver = \"d\"\nconnection = \"hunter2\"\noptions = { uri = \"hunter2\" }",
                "uri",
            ),
            ("driver = \"d\"\noptions = \"hunter2\"", "must be a table"),
            ("driver = \"d\"\noptions = { port = 5432 }", "\"port\""),
            (
                "driver = \"d\"\noptions = { adbc.password = \"hunter2\" }",
                "in quotes",
            ),
            (
                "driver = \"d\"\nconnection = \"hunter2\"\npassword = \"hunter2\"",
                "\"password\" does not apply",
            ),
        ] {
            let error = place(settings).err().expect(settings).to_string();
            assert!(error.contains(expected), "{settings}: {error}");
            assert!(!error.contains("hunter2"), "{settings}: {error}");
        }
        assert!(place("driver = \"/lib/x.so\"\nconnection = \"u\"").is_ok());
    }
}
