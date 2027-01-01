//! What publishing has to know about the database behind a driver, because ADBC can't tell: which
//! table a name stands for, where the comment and the columns of a table are, and how it is
//! renamed and locked.
//!
//! Only the drivers in `DIALECTS` that were tested can publish. The rows are loaded outside of the
//! transaction that replaces them, as Snowflake's driver starts every load with a statement that
//! commits it.

use crate::connectors::databases::postgres;
use crate::connectors::databases::shared::connection::decode;
use crate::connectors::databases::Connection;
use crate::util::sql::{quote_ident, quote_literal};
use datafusion::arrow::datatypes::DataType;
use std::collections::BTreeMap;

use super::URI;

#[cfg_attr(not(feature = "adbc"), allow(dead_code))]
pub(super) struct Dialect {
    /// The driver's.
    pub(super) name: &'static str,
    /// Whether the tests of publishing have passed with it.
    pub(super) tested: bool,
    /// A name as the database stores it. Every statement has it in quotes.
    pub(super) stored: fn(&str) -> String,
    pub(super) home: fn(&BTreeMap<String, String>) -> Result<Home, String>,
    /// Selects the names and comments of what is in a schema and starts with a prefix.
    pub(super) comments: fn(&str, &str) -> String,
    /// Selects the names and types of the columns of a table in a schema, in their order.
    pub(super) columns: fn(&str, &str) -> String,
    /// The type of a column that the driver declares as one that says less.
    pub(super) declared: fn(&DataType) -> Option<String>,
    /// How `ALTER TABLE ... RENAME TO` names the table in its schema.
    pub(super) renamed: fn(&str, &str) -> String,
    /// Keeps other publishes out of a table that this transaction hasn't written to.
    pub(super) lock: Option<fn(&str) -> String>,
}

/// Where a table is that is named without a schema.
#[derive(Debug, PartialEq, Clone)]
pub(super) struct Home {
    /// The same text however the connection is written, and whoever logs in.
    pub(super) server: String,
    pub(super) schema: String,
}

static DIALECTS: [Dialect; 2] = [
    Dialect {
        name: "postgresql",
        tested: true,
        stored: str::to_string,
        home: postgresql_home,
        comments: |schema, prefix| {
            format!(
                "SELECT c.relname::text, obj_description(c.oid, 'pg_class') FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = {} AND {}",
                quote_literal(schema),
                starts_with("c.relname::text", prefix)
            )
        },
        columns: |schema, table| {
            format!(
                "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
                 WHERE a.attrelid = {}::regclass AND a.attnum > 0 AND NOT a.attisdropped \
                 ORDER BY a.attnum",
                quote_literal(&in_schema(schema, table))
            )
        },
        // The driver's `NUMERIC` has neither.
        declared: |sent| match sent {
            DataType::Decimal128(p, s) => Some(format!("numeric({p},{s})")),
            _ => None,
        },
        renamed: |_, table| quote_ident(table),
        lock: Some(|table| format!("LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE")),
    },
    Dialect {
        name: "snowflake",
        // Until the tests have passed with an account.
        tested: false,
        stored: str::to_ascii_uppercase,
        home: snowflake_home,
        comments: |schema, prefix| {
            format!(
                "SELECT table_name, comment FROM information_schema.tables \
                 WHERE table_schema = {} AND {}",
                quote_literal(schema),
                starts_with("table_name", prefix)
            )
        },
        columns: |schema, table| {
            format!(
                "SELECT column_name, data_type \
                 || COALESCE('(' || numeric_precision || ',' || numeric_scale || ')', '') \
                 || COALESCE('(' || character_maximum_length || ')', '') \
                 || COALESCE('(' || datetime_precision || ')', '') \
                 FROM information_schema.columns \
                 WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position",
                quote_literal(schema),
                quote_literal(table)
            )
        },
        declared: |_| None,
        // Without the schema it would move the table to that of the session.
        renamed: in_schema,
        // Its `DELETE` locks the table.
        lock: None,
    },
];

pub(super) fn dialect(driver: &str) -> Result<&'static Dialect, String> {
    let tested = || DIALECTS.iter().filter(|dialect| dialect.tested);
    tested().find(|d| d.name == driver).ok_or_else(|| {
        let names: Vec<String> = tested().map(|d| format!("\"{}\"", d.name)).collect();
        format!(
            "the ADBC driver \"{driver}\" can only be read with: a model can be published through \
             those that pqflow was tested with, given by name: {}",
            names.join(", ")
        )
    })
}

pub(super) fn in_schema(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Not `LIKE`, where a `_` stands for any character.
fn starts_with(name: &str, prefix: &str) -> String {
    let length = prefix.len();
    format!("left({name}, {length}) = {}", quote_literal(prefix))
}

/// Only a URL, as a list of `key=value` can take the host from the environment.
fn postgresql_home(options: &BTreeMap<String, String>) -> Result<Home, String> {
    let url = options.get(URI).ok_or("needs a connection")?;
    let at = Connection::parse(&postgres::URL, url)?;
    let (host, port) = (at.host.to_ascii_lowercase(), at.port);
    Ok(Home {
        server: format!("{host:?} {port} {:?}", at.database),
        schema: postgres::DEFAULT_SCHEMA.into(),
    })
}

/// `[snowflake://]user[:password]@account/database[/schema][?key=value&..]`. The driver's options
/// come before what the connection says, as the driver has it.
fn snowflake_home(options: &BTreeMap<String, String>) -> Result<Home, String> {
    let uri = options.get(URI).map_or("", String::as_str);
    let uri = uri.strip_prefix("snowflake://").unwrap_or(uri);
    let (place, query) = uri.split_once('?').unwrap_or((uri, ""));
    let place = place.rsplit_once('@').map_or("", |(_, place)| place);
    let mut parts = place.split('/');
    // One with a port is a host, and then `account` has the account.
    let host = parts.next().filter(|host| !host.contains(':'));
    let find = |option: &str, key: &str, part: Option<&str>| {
        let option = options.get(&format!("adbc.snowflake.sql.{option}"));
        let pairs = query.split('&').filter_map(|pair| pair.split_once('='));
        let mut values = pairs.filter(|(k, _)| *k == key).map(|(_, v)| v);
        let value = values.next_back();
        let found = option.cloned().or_else(|| decode(value.or(part)?));
        found.filter(|text| !text.is_empty())
    };
    let account = find("account", "account", host);
    let database = find("db", "database", parts.next());
    let schema = find("schema", "schema", parts.next());
    let (Some(account), Some(database)) = (account, database) else {
        return Err(
            "connection must name the account and the database, such as \
             snowflake://user:password@account/database/schema"
                .into(),
        );
    };
    let account = account.to_ascii_uppercase();
    let account = account.trim_end_matches(".SNOWFLAKECOMPUTING.COM");
    Ok(Home {
        server: format!("{account:?} {:?}", database.to_ascii_uppercase()),
        schema: schema.map_or("PUBLIC".into(), |schema| schema.to_ascii_uppercase()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        let pairs = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        pairs.collect()
    }

    #[test]
    fn a_table_of_snowflake_is_the_same_however_the_connection_is_written() {
        let expected = Home {
            server: r#""ORG-SHOP" "SALES""#.into(),
            schema: "BI".into(),
        };
        for pairs in [
            &[("uri", "snowflake://bob:p@w@org-shop/sales/bi?warehouse=w")][..],
            &[("uri", "al@ORG-SHOP.snowflakecomputing.com/Sales/BI")],
            &[(
                "uri",
                "al:pw@localhost:443/sales/bi?account=org-shop&role=r",
            )],
            &[
                ("uri", "bob:pw@org-shop/other/bi"),
                ("adbc.snowflake.sql.db", "sales"),
            ],
            &[
                ("username", "bob"),
                ("adbc.snowflake.sql.account", "org-shop"),
                ("adbc.snowflake.sql.db", "sales"),
                ("adbc.snowflake.sql.schema", "bi"),
            ],
        ] {
            assert_eq!(snowflake_home(&options(pairs)).unwrap(), expected);
        }
        let home = snowflake_home(&options(&[("uri", "bob:pw@org-shop/sales")])).unwrap();
        assert_eq!(home.schema, "PUBLIC");
    }

    #[test]
    fn a_connection_to_snowflake_has_to_name_the_account_and_the_database() {
        for uri in ["hunter2", "bob:hunter2@shop", "bob:hunter2@host:443/sales"] {
            let error = snowflake_home(&options(&[("uri", uri)])).unwrap_err();
            assert!(error.contains("the account and the database"), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn a_driver_that_was_not_tested_cannot_publish() {
        for driver in ["snowflake", "bigquery", "/opt/adbc/libpostgresql.so"] {
            let error = dialect(driver).err().unwrap();
            assert!(error.contains(driver), "{error}");
            assert!(error.ends_with("\"postgresql\""), "{error}");
        }
    }
}
