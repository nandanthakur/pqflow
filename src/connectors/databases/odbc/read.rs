//! A database reached through an ODBC driver the user installs: the connection string, the
//! query and how the types a driver reports are read. The client is `arrow-odbc`'s, not the
//! library's reader, which drops an error that comes after the first rows.
//!
//! Drivers and their databases differ, so nothing is taken on trust: no filter or `LIMIT` is
//! pushed down, any column may hold a NULL, and whole numbers are fetched as 64 bits whatever
//! their size, then cast.

use super::found_by;
use crate::connectors::databases::shared::connection::RawConnection;
use crate::connectors::databases::shared::select::{
    self, blocking, Abilities, Column, LibraryError, Limit, Pool, Rows,
};
use crate::connectors::databases::shared::waits::Waits;
use crate::util::connection_text::{attributes, is_secret};
use arrow_odbc::odbc_api::{environment, Connection, ConnectionOptions, Cursor, ResultSetMetadata};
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
    let label = select::label(source, kind, name);
    let odbc = Odbc(Arc::from(connection.0.as_str()));
    let secrets = secrets(&connection.0);
    let clean = move |error: &str| match secrets.iter().any(|s| error.contains(s)) {
        true => "the driver reported an error; it is not shown because its text contains \
                 part of the connection string"
            .to_string(),
        false => error.to_string(),
    };
    let fail = |e: LibraryError| select::failure(&label, &clean(&e.to_string()));
    let (for_columns, table) = (odbc.clone(), name.to_string());
    let (from, columns) = blocking(move || for_columns.columns(&table))
        .await
        .map_err(fail)?;
    Ok(select::provider(
        Box::new(odbc),
        Box::new(clean),
        Box::new(|_, _| None),
        Abilities {
            limit: Limit::Here,
            join_keys: false,
            waits: Waits::default(),
        },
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
