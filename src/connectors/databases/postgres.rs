//! Postgres: the connection, and how each column type is selected and compared.

use super::{Connection, DatabaseType, Form, ServerUrl};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "postgres",
    title: "Postgres",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "postgres")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::Postgres(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "postgres"))]
        open: None,
    },
};

pub(crate) const URL: ServerUrl = ServerUrl {
    schemes: &["postgres", "postgresql"],
    default_port: 5432,
    ssl_modes: &["disable", "prefer", "require", "verify-ca", "verify-full"],
    root_cert: true,
    web: false,
    cluster: false,
};

/// The schema of a table that is named without one.
const DEFAULT_SCHEMA: &str = "public";

pub(crate) fn schema_and_table(name: &str) -> (&str, &str) {
    name.split_once('.').unwrap_or((DEFAULT_SCHEMA, name))
}

/// One table of one server, whoever logs in: the same text however its connection is written.
/// The run state holds a hash of it, so another text publishes every model again.
pub(crate) fn target(connection: &Connection, table: &str) -> String {
    format!(
        "Target {{ host: {:?}, port: {}, database: {:?}, table: {:?} }}",
        connection.host.to_ascii_lowercase(),
        connection.port,
        connection.database,
        schema_and_table(table)
    )
}

#[cfg(feature = "postgres")]
pub(crate) use read::{columns_sql, connect};

#[cfg(feature = "postgres")]
mod read {
    use super::DEFAULT_SCHEMA;
    use crate::connectors::databases::shared::select::{Column, Comparable, LibraryError, Pool};
    use crate::connectors::databases::shared::server::{self, decimal, Server};
    use crate::connectors::databases::Connection;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::common::ScalarValue;
    use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
    use datafusion_table_providers::util::secrets::to_secret_map;
    use std::collections::HashMap;

    /// The digits after the point of a `numeric` declared without any.
    const BARE_NUMERIC: (u8, i8) = (38, 20);

    pub(super) struct Postgres(pub(super) Connection);

    impl Server for Postgres {
        async fn connect(&mut self) -> Result<Box<dyn Pool>, LibraryError> {
            Ok(server::pool(connect(&self.0).await?))
        }

        fn clean(&self, error: &str) -> String {
            self.0.explain(error)
        }

        fn quoted(&self, schema: Option<&str>, table: &str) -> String {
            format!("\"{}\".\"{table}\"", schema.unwrap_or(DEFAULT_SCHEMA))
        }

        fn columns_sql(&self, schema: Option<&str>, table: &str) -> String {
            columns_sql(schema.unwrap_or(DEFAULT_SCHEMA), table)
        }

        fn column(&self, name: &str, declared: &str) -> Option<Column> {
            Some(column(name.to_string(), declared))
        }

        fn join_keys(&self) -> bool {
            true
        }

        // A plain number is an `integer`, and Postgres can't look up a `smallint` in a list of
        // those. In quotes it has the column's type.
        fn literal(&self, value: &ScalarValue, standard: String) -> Option<String> {
            Some(match value {
                ScalarValue::Int16(_) => format!("'{standard}'"),
                _ => standard,
            })
        }
    }

    pub(crate) async fn connect(
        connection: &Connection,
    ) -> Result<PostgresConnectionPool, LibraryError> {
        // The library joins these into a `key=value` string.
        let quoted = |text: &str| format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"));
        let mut params = HashMap::from([
            ("host".to_string(), quoted(&connection.host)),
            ("port".to_string(), connection.port.to_string()),
            ("user".to_string(), quoted(&connection.user)),
            ("db".to_string(), quoted(&connection.database)),
            ("application_name".to_string(), "pqflow".to_string()),
        ]);
        for (key, value) in [
            ("pass", &connection.password),
            ("sslmode", &connection.sslmode),
            ("sslrootcert", &connection.sslrootcert),
        ] {
            if let Some(value) = value {
                params.insert(key.to_string(), value.clone());
            }
        }
        Ok(PostgresConnectionPool::new(to_secret_map(params)).await?)
    }

    /// Every column with its declared type. The names were checked to be identifiers.
    pub(crate) fn columns_sql(schema: &str, table: &str) -> String {
        format!(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod)::text \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{schema}' AND c.relname = '{table}' \
             AND c.relkind IN ('r', 'v', 'm', 'f', 'p') AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum"
        )
    }

    /// Any type without an Arrow counterpart is read as Postgres prints it.
    fn column(name: String, declared: &str) -> Column {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let as_is = |data_type| (data_type, quoted.clone());
        let text = |data_type| (data_type, format!("{quoted}::text"));
        // Microseconds and days as numbers: the library loses dates outside the
        // nanosecond range, and Postgres refuses `infinity` here.
        let micros = format!("(extract(epoch from {quoted}) * 1000000)::bigint");
        let micros_of = |zone: Option<&str>| {
            let zone = zone.map(Into::into);
            (
                DataType::Timestamp(TimeUnit::Microsecond, zone),
                micros.clone(),
            )
        };
        let ((data_type, select), filter) = match declared {
            "smallint" => (as_is(DataType::Int16), true),
            "integer" => (as_is(DataType::Int32), true),
            "bigint" => (as_is(DataType::Int64), true),
            "boolean" => (as_is(DataType::Boolean), true),
            "real" => (as_is(DataType::Float32), false),
            "double precision" => (as_is(DataType::Float64), false),
            "bytea" => (as_is(DataType::Binary), false),
            "date" => (
                (DataType::Date32, format!("({quoted} - DATE '1970-01-01')")),
                true,
            ),
            "timestamp with time zone" => (micros_of(Some("UTC")), false),
            "text" => (as_is(DataType::Utf8), true),
            _ if declared.starts_with("character varying") => (as_is(DataType::Utf8), true),
            _ if declared.starts_with("timestamp") && !declared.contains("with time zone") => {
                (micros_of(None), true)
            }
            _ => (text(numeric(declared).unwrap_or(DataType::Utf8)), false),
        };
        Column {
            select: format!("{select} AS {quoted}"),
            filter: filter.then(|| Comparable {
                text: data_type == DataType::Utf8,
                sql: quoted,
                slack: 0,
            }),
            data_type,
            name,
        }
    }

    /// `numeric` or `numeric(p,s)`; `None` for other types and for one Arrow can't hold.
    fn numeric(declared: &str) -> Option<DataType> {
        let digits = declared.strip_prefix("numeric")?;
        if digits.is_empty() {
            return Some(DataType::Decimal128(BARE_NUMERIC.0, BARE_NUMERIC.1));
        }
        let (precision, scale) = digits
            .strip_prefix('(')?
            .strip_suffix(')')?
            .split_once(',')?;
        decimal(precision, scale)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_smallint_is_compared_with_smallints() {
            let connection = "postgres://u:p@h/d";
            let server = Postgres(Connection::parse(&super::super::URL, connection).unwrap());
            for (value, expected) in [
                (ScalarValue::Int16(Some(-5)), "'-5'"),
                (ScalarValue::Int32(Some(-5)), "-5"),
                (ScalarValue::Int64(Some(-5)), "-5"),
            ] {
                let literal = server.literal(&value, "-5".into());
                assert_eq!(literal.as_deref(), Some(expected), "{value:?}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_target_keeps_the_text_that_state_files_hold() {
        let text = |url, table| target(&Connection::parse(&URL, url).unwrap(), table);
        let expected = "Target { host: \"db\", port: 5432, database: \"shop\", \
                        table: (\"public\", \"orders\") }";
        assert_eq!(text("postgres://bob:pw@DB/shop", "orders"), expected);
        assert_eq!(
            text("postgresql://al@db:5432/shop", "public.orders"),
            expected
        );
        assert_ne!(text("postgres://bob:pw@db/shop", "bi.orders"), expected);
    }
}
