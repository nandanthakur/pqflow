//! ClickHouse over its HTTP interface: the connection, how each column type is selected
//! and compared, and the client. The client is the `clickhouse` crate's, not the library's
//! pool, which decodes one batch from each piece of the response and drops the rest of it.

use super::{DatabaseType, Form, ServerUrl};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "clickhouse",
    title: "ClickHouse",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "clickhouse")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::ClickHouse(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "clickhouse"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["clickhouse"],
    default_port: 8443,
    ssl_modes: &["disable", "verify-full"],
    // The client has the system's roots only.
    root_cert: false,
    web: false,
    cluster: false,
};

#[cfg(feature = "clickhouse")]
pub(crate) use read::{clean, client, described};

#[cfg(feature = "clickhouse")]
mod read {
    use crate::connectors::databases::shared::select::{
        Column, Comparable, LibraryError, Pool, Rows,
    };
    use crate::connectors::databases::shared::server::{decimal, Server};
    use crate::connectors::databases::Connection;
    use clickhouse::query::BytesCursor;
    use clickhouse::Client;
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::buffer::Buffer;
    use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
    use datafusion::arrow::ipc::reader::StreamDecoder;
    use datafusion::common::ScalarValue;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::physical_plan::stream::RecordBatchReceiverStream;
    use std::error::Error;

    pub(super) struct ClickHouse(pub(super) Connection);

    impl Server for ClickHouse {
        async fn connect(&mut self) -> Result<Box<dyn Pool>, LibraryError> {
            Ok(Box::new(Http(client(&self.0))))
        }

        fn clean(&self, error: &str) -> String {
            clean(&self.0, error)
        }

        fn quoted(&self, schema: Option<&str>, table: &str) -> String {
            match schema {
                Some(schema) => format!("`{schema}`.`{table}`"),
                None => format!("`{table}`"),
            }
        }

        fn columns_sql(&self, schema: Option<&str>, table: &str) -> String {
            let database = schema.map_or("currentDatabase()".to_string(), |s| format!("'{s}'"));
            // An ephemeral column has no stored value.
            format!(
                "SELECT name, type FROM system.columns \
                 WHERE database = {database} AND table = '{table}' AND default_kind <> 'EPHEMERAL' \
                 ORDER BY position"
            )
        }

        fn column(&self, name: &str, declared: &str) -> Option<Column> {
            let quoted = format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"));
            let declared = plain_type(declared);
            let (base, arguments) = match declared.split_once('(') {
                Some((base, rest)) => (base, rest.strip_suffix(')')?),
                None => (declared, ""),
            };
            let printed = format!("toString({quoted})");
            let timestamp = |unit| DataType::Timestamp(unit, None);
            let (data_type, select, filter) = match base {
                "Int8" => (DataType::Int8, quoted.clone(), true),
                "Int16" => (DataType::Int16, quoted.clone(), true),
                "Int32" => (DataType::Int32, quoted.clone(), true),
                "Int64" => (DataType::Int64, quoted.clone(), true),
                "UInt8" => (DataType::UInt8, quoted.clone(), true),
                "UInt16" => (DataType::UInt16, quoted.clone(), true),
                "UInt32" => (DataType::UInt32, quoted.clone(), true),
                "UInt64" => (DataType::UInt64, quoted.clone(), true),
                "Int128" | "UInt128" => (DataType::Decimal256(39, 0), printed, false),
                "Bool" => (DataType::Boolean, quoted.clone(), true),
                "Float32" => (DataType::Float32, quoted.clone(), false),
                "Float64" => (DataType::Float64, quoted.clone(), false),
                "BFloat16" => (DataType::Float32, format!("toFloat32({quoted})"), false),
                "Decimal" => {
                    let (precision, scale) = arguments.split_once(',')?;
                    (decimal(precision, scale)?, quoted.clone(), false)
                }
                // As Date32: older servers send a Date as a number.
                "Date" | "Date32" => (DataType::Date32, format!("toDate32({quoted})"), true),
                "DateTime" => (
                    timestamp(TimeUnit::Microsecond),
                    format!("toDateTime64({quoted}, 6, 'UTC')"),
                    true,
                ),
                "DateTime64" => {
                    let digits: u8 = arguments.split(',').next()?.trim().parse().ok()?;
                    match digits {
                        0..=6 => (
                            timestamp(TimeUnit::Microsecond),
                            format!("toDateTime64({quoted}, 6, 'UTC')"),
                            true,
                        ),
                        // As text: ClickHouse would turn a year after 2262 into 2262, and
                        // the cast here fails.
                        7..=8 => (
                            timestamp(TimeUnit::Nanosecond),
                            format!("toString({quoted}, 'UTC')"),
                            false,
                        ),
                        _ => (
                            timestamp(TimeUnit::Nanosecond),
                            format!("toDateTime64({quoted}, 9, 'UTC')"),
                            false,
                        ),
                    }
                }
                "String" => (DataType::Utf8, quoted.clone(), true),
                // Without the zero bytes that pad it.
                "FixedString" => (DataType::Utf8, printed, true),
                "Int256" | "UInt256" | "Time" | "Time64" | "UUID" | "IPv4" | "IPv6" | "Enum8"
                | "Enum16" | "Array" | "Map" | "Tuple" | "Nested" | "JSON" => {
                    (DataType::Utf8, printed, false)
                }
                _ => return None,
            };
            Some(Column {
                name: name.to_string(),
                // No alias: ClickHouse would use it in `WHERE` too.
                select,
                filter: filter.then(|| Comparable {
                    text: data_type == DataType::Utf8,
                    sql: quoted,
                    slack: 0,
                }),
                data_type,
            })
        }

        // `DATE` and `TIMESTAMP` literals are a Date, which wraps around in 2149, and a
        // DateTime, which has no fractions.
        fn literal(&self, value: &ScalarValue, standard: String) -> Option<String> {
            let text = match value.data_type() {
                DataType::Date32 => standard.strip_prefix("DATE ")?,
                DataType::Timestamp(..) => standard.strip_prefix("TIMESTAMP ")?,
                _ => return Some(standard),
            };
            // Years that every version and type holds: others are moved to the nearest.
            let year: u16 = text.get(1..5)?.parse().ok()?;
            if !(1970..2200).contains(&year) {
                return None;
            }
            Some(match value.data_type() {
                DataType::Date32 => format!("toDate32({text})"),
                _ => format!("toDateTime64({text}, 6, 'UTC')"),
            })
        }
    }

    pub(crate) fn client(connection: &Connection) -> Client {
        let scheme = match connection.sslmode.as_deref() {
            Some("disable") => "http",
            _ => "https",
        };
        Client::default()
            .with_url(format!("{scheme}://{}", connection.address()))
            .with_database(&connection.database)
            .with_user(&connection.user)
            .with_password(connection.password.as_deref().unwrap_or_default())
    }

    /// An error's text without the login.
    pub(crate) fn clean(connection: &Connection, error: &str) -> String {
        // ClickHouse starts a refused login with the bare user name.
        let user = format!("DB::Exception: {}: ", connection.user);
        connection.clean(&error.replace(&user, "DB::Exception: "))
    }

    /// The type inside `Nullable`, `LowCardinality` and `SimpleAggregateFunction`, whose
    /// values read as that type.
    fn plain_type(declared: &str) -> &str {
        let declared = declared.trim();
        let inside = |wrapper: &str| declared.strip_prefix(wrapper)?.strip_suffix(')');
        if let Some(inner) = inside("Nullable(").or_else(|| inside("LowCardinality(")) {
            return plain_type(inner);
        }
        match inside("SimpleAggregateFunction(").and_then(|inner| inner.split_once(',')) {
            Some((_, inner)) => plain_type(inner),
            None => declared,
        }
    }

    struct Http(Client);

    impl Pool for Http {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            Box::pin(async move {
                // `query` would read a `?` in the SQL as a value to fill in.
                let response = self.0.query_raw(sql).fetch_bytes("ArrowStream");
                let mut batches = Batches {
                    response: response.map_err(described)?,
                    decoder: StreamDecoder::new(),
                    received: Buffer::default(),
                };
                let first = batches.next().await?;
                let schema = first.as_ref().map(RecordBatch::schema);
                let schema = schema.unwrap_or_else(|| SchemaRef::new(Schema::empty()));
                Ok(batches.stream(schema, first))
            })
        }
    }

    /// The batches of a response in the Arrow stream format.
    struct Batches {
        response: BytesCursor,
        decoder: StreamDecoder,
        /// Received and not decoded yet: one piece may hold several batches.
        received: Buffer,
    }

    impl Batches {
        async fn next(&mut self) -> Result<Option<RecordBatch>, LibraryError> {
            loop {
                while !self.received.is_empty() {
                    if let Some(batch) = self.decoder.decode(&mut self.received)? {
                        return Ok(Some(batch));
                    }
                }
                match self.response.next().await.map_err(described)? {
                    Some(bytes) => self.received = Buffer::from(bytes),
                    None => {
                        self.decoder.finish()?;
                        return Ok(None);
                    }
                }
            }
        }

        fn stream(
            mut self,
            schema: SchemaRef,
            first: Option<RecordBatch>,
        ) -> SendableRecordBatchStream {
            let mut builder = RecordBatchReceiverStream::builder(schema, 1);
            let tx = builder.tx();
            builder.spawn(async move {
                let mut next = first;
                while let Some(batch) = next {
                    if tx.send(Ok(batch)).await.is_err() {
                        break;
                    }
                    next = self.next().await?;
                }
                Ok(())
            });
            builder.build()
        }
    }

    /// The client's error with its causes, which its text leaves out.
    pub(crate) fn described(error: clickhouse::error::Error) -> LibraryError {
        let mut text = match &error {
            clickhouse::error::Error::BadResponse(answer) => return answer.clone().into(),
            clickhouse::error::Error::Network(_) => "Cannot connect to the server".to_string(),
            _ => error.to_string(),
        };
        let mut cause = error.source();
        while let Some(error) = cause {
            text.push_str(&format!(": {error}"));
            cause = error.source();
        }
        text.into()
    }
}
