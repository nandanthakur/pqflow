//! A database reached through an ODBC driver the user installs: the connection string, the
//! query and how the types a driver reports are read. The client is `arrow-odbc`'s, not the
//! library's reader, which drops an error that comes after the first rows.
//!
//! Drivers and their databases differ, so nothing is taken on trust: no filter or `LIMIT` is
//! pushed down, any column may hold a NULL, and whole numbers are fetched as 64 bits whatever
//! their size, then cast.

use super::{DatabaseType, Form};

pub(super) const TYPE: DatabaseType = DatabaseType {
    name: "odbc",
    title: "ODBC",
    form: Form::Raw {
        check,
        #[cfg(feature = "odbc")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "odbc"))]
        open: None,
    },
};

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

/// The `key=value;` pairs, whose values may be in braces, where `}}` is a `}`.
fn attributes(text: &str) -> Option<Vec<(&str, String)>> {
    let mut attributes = Vec::new();
    let mut rest = text.trim_start_matches([';', ' ']);
    while !rest.is_empty() {
        let (key, after) = rest.split_once('=')?;
        let key = key.trim();
        if key.is_empty() || key.contains([';', '{', '}', '/', '\0']) {
            return None;
        }
        let after = after.trim_start();
        let mut value = String::new();
        if let Some(mut quoted) = after.strip_prefix('{') {
            loop {
                let (part, tail) = quoted.split_once('}')?;
                value.push_str(part);
                match tail.strip_prefix('}') {
                    Some(tail) => {
                        value.push('}');
                        quoted = tail;
                    }
                    None => {
                        rest = tail.trim_start();
                        break;
                    }
                }
            }
            if !(rest.is_empty() || rest.starts_with(';')) {
                return None;
            }
        } else {
            let end = after.find(';').unwrap_or(after.len());
            value.push_str(after[..end].trim_end());
            rest = &after[end..];
        }
        attributes.push((key, value));
        rest = rest.trim_start_matches([';', ' ']);
    }
    (!attributes.is_empty()).then_some(attributes)
}

/// Whether a key holds something to hide. Every driver names its keys itself.
fn is_secret(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    ["pwd", "pass", "secret", "token", "key"]
        .iter()
        .any(|word| key.contains(word))
}

/// Whether a connection string spells out a password.
pub(super) fn has_password(connection: &str) -> bool {
    attributes(connection).is_some_and(|attributes| {
        attributes
            .iter()
            .any(|(key, value)| is_secret(key) && !value.is_empty())
    })
}

#[cfg(feature = "odbc")]
mod read {
    use super::{attributes, found_by, is_secret};
    use crate::database::table::{self, Column, LibraryError, Limit, Pool, Rows};
    use crate::database::RawConnection;
    use arrow_odbc::odbc_api::{
        environment, Connection, ConnectionOptions, Cursor, ResultSetMetadata,
    };
    use arrow_odbc::{arrow_schema_from, OdbcReader, OdbcReaderBuilder, TextEncoding};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatchReader;
    use datafusion::catalog::TableProvider;
    use datafusion::error::Result;
    use datafusion::physical_plan::stream::RecordBatchReceiverStream;
    use std::sync::Arc;

    const LOGIN_TIMEOUT_SECONDS: u32 = 30;
    /// The longest text, in UTF-16 units, and binary value that is read. A longer one is an
    /// error: ODBC needs room for the longest value of every row it fetches at once.
    const MAX_VALUE: usize = 1024 * 1024;
    const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
    const MAX_BATCH_ROWS: usize = 8192;

    pub(super) async fn open(
        source: &str,
        kind: &str,
        name: &str,
        connection: &RawConnection,
    ) -> Result<Arc<dyn TableProvider>> {
        let label = table::label(source, kind, name);
        let odbc = Odbc(Arc::from(connection.0.as_str()));
        let secrets = secrets(&connection.0);
        let clean = move |error: &str| match secrets.iter().any(|s| error.contains(s)) {
            true => "the driver reported an error; it is not shown because its text contains \
                     part of the connection string"
                .to_string(),
            false => error.to_string(),
        };
        let fail = |e: LibraryError| table::failure(&label, &clean(&e.to_string()));
        let (for_columns, table) = (odbc.clone(), name.to_string());
        let (from, columns) = blocking(move || for_columns.columns(&table))
            .await
            .map_err(fail)?;
        Ok(table::provider(
            Box::new(odbc),
            Box::new(clean),
            Box::new(|_, _| None),
            Limit::Here,
            label,
            from,
            columns,
        ))
    }

    /// The texts no error may show: the connection string, and its passwords.
    fn secrets(connection: &str) -> Vec<String> {
        let attributes = attributes(connection).unwrap_or_default();
        let passwords = attributes.into_iter().filter(|(key, _)| is_secret(key));
        let mut secrets: Vec<String> = passwords
            .map(|(_, value)| value)
            .filter(|value| !value.is_empty())
            .collect();
        secrets.push(connection.to_string());
        secrets
    }

    async fn blocking<T: Send + 'static>(
        work: impl FnOnce() -> std::result::Result<T, LibraryError> + Send + 'static,
    ) -> std::result::Result<T, LibraryError> {
        tokio::task::spawn_blocking(work).await?
    }

    /// The connection string. Every query connects anew.
    #[derive(Clone)]
    struct Odbc(Arc<str>);

    impl Odbc {
        fn connect(&self) -> std::result::Result<Connection<'static>, LibraryError> {
            let options = ConnectionOptions {
                login_timeout_sec: Some(LOGIN_TIMEOUT_SECONDS),
                ..Default::default()
            };
            environment()?
                .connect_with_connection_string(&self.0, options)
                .map_err(|e| {
                    let by = found_by(&attributes(&self.0).unwrap_or_default());
                    format!("could not connect with {}: {e}", by.unwrap_or_default()).into()
                })
        }

        /// The table's name as the driver wants it quoted, and its columns.
        fn columns(&self, table: &str) -> std::result::Result<(String, Vec<Column>), LibraryError> {
            let connection = self.connect()?;
            let quote = connection.identifier_quote_char()?;
            let quoted = |name: &str| match quote {
                Some(quote) => {
                    let escaped = name.replace(quote, &format!("{quote}{quote}"));
                    Ok(format!("{quote}{escaped}{quote}"))
                }
                None if name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => {
                    Ok(name.to_string())
                }
                None => Err(format!(
                    "the driver has no way to quote the column name '{name}'; read a view that \
                     renames it"
                )),
            };
            let from = table
                .split('.')
                .map(quoted)
                .collect::<std::result::Result<Vec<_>, _>>()?
                .join(".");
            let dbms = connection.database_management_system_name()?;
            let sql = format!("SELECT * FROM {from} WHERE 1 = 0");
            let mut cursor = connection
                .execute(&sql, (), None)?
                .ok_or("the driver returned no result")?;
            let columns = arrow_schema_from(&mut cursor, Some(&dbms), true)?
                .fields()
                .iter()
                .zip(1u16..)
                .map(|(field, number)| {
                    let unsigned =
                        field.data_type().is_integer() && cursor.column_is_unsigned(number)?;
                    Ok(Column {
                        name: field.name().clone(),
                        data_type: stored(field.data_type(), unsigned),
                        select: quoted(field.name())?,
                        filter: None,
                    })
                })
                .collect::<std::result::Result<Vec<_>, LibraryError>>()?;
            Ok((from, columns))
        }

        fn read(
            &self,
            sql: &str,
        ) -> std::result::Result<OdbcReader<impl Cursor + Send + 'static>, LibraryError> {
            let connection = self.connect()?;
            let dbms = connection.database_management_system_name()?;
            let mut cursor = connection
                .into_cursor(sql, (), None)
                .map_err(|e| e.error)?
                .ok_or("the driver returned no result")?;
            let schema = arrow_schema_from(&mut cursor, Some(&dbms), true)?;
            let mut fields = Vec::new();
            for (field, number) in schema.fields().iter().zip(1u16..) {
                let unsigned =
                    field.data_type() == &DataType::Int64 && cursor.column_is_unsigned(number)?;
                fields.push(Field::new(
                    field.name(),
                    fetched(field.data_type(), unsigned),
                    true,
                ));
            }
            Ok(OdbcReaderBuilder::new()
                .with_schema(Arc::new(Schema::new(fields)))
                .with_max_text_size(MAX_VALUE)
                .with_max_binary_size(MAX_VALUE)
                .with_max_bytes_per_batch(MAX_BATCH_BYTES)
                .with_max_num_rows_per_batch(MAX_BATCH_ROWS)
                .with_fallibale_allocations(true)
                // Unlike the default, not up to the locale.
                .with_payload_text_encoding(TextEncoding::Utf16)
                .build(cursor)?)
        }
    }

    /// The type of a column, given the one its driver reports.
    fn stored(reported: &DataType, unsigned: bool) -> DataType {
        match reported {
            DataType::Int16 if unsigned => DataType::Int32,
            DataType::Int32 if unsigned => DataType::Int64,
            DataType::Int64 if unsigned => UNSIGNED_BIGINT,
            // Some drivers, such as SQLite's, report no digits after the second and send them
            // anyway, and `arrow-odbc` would cut them off.
            DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, zone) => {
                DataType::Timestamp(TimeUnit::Microsecond, zone.clone())
            }
            // Parquet has no seconds.
            DataType::Time32(TimeUnit::Second) => DataType::Time32(TimeUnit::Millisecond),
            // Not every driver pads a value to the length it reports, and `arrow-odbc` panics
            // on one that is shorter.
            DataType::FixedSizeBinary(_) => DataType::Binary,
            other => other.clone(),
        }
    }

    const UNSIGNED_BIGINT: DataType = DataType::Decimal128(20, 0);

    /// The type the driver is asked for: one it can't cut a value short to fit.
    fn fetched(reported: &DataType, unsigned: bool) -> DataType {
        match reported {
            DataType::Int64 if unsigned => UNSIGNED_BIGINT,
            integer if integer.is_integer() => DataType::Int64,
            // Numbers aside, a column is fetched as it is stored, but for a time of day in
            // seconds, which has only that form.
            DataType::Time32(TimeUnit::Second) => reported.clone(),
            other => stored(other, false),
        }
    }

    impl Pool for Odbc {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            let (odbc, sql) = (self.clone(), sql.to_string());
            Box::pin(async move {
                let reader = blocking(move || odbc.read(&sql)).await?;
                let schema: SchemaRef = reader.schema();
                let mut builder = RecordBatchReceiverStream::builder(schema, 2);
                let tx = builder.tx();
                builder.spawn_blocking(move || {
                    for batch in reader {
                        if tx.blocking_send(Ok(batch?)).is_err() {
                            // The query was dropped, or has all the rows it needs.
                            break;
                        }
                    }
                    Ok(())
                });
                Ok(builder.build())
            })
        }
    }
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

    #[test]
    fn finds_a_password_under_any_of_its_names() {
        for text in ["Driver=x;PWD=pw", "DSN=x;Password={p}", "DSN=x;AuthToken=t"] {
            assert!(has_password(text), "{text}");
        }
        for text in ["Driver=x;PWD=;UID=bob", "DSN=x", "data/shop.db"] {
            assert!(!has_password(text), "{text}");
        }
    }
}
