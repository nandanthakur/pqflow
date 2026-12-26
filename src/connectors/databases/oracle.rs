//! Oracle Database: the connection, and how each column type is selected and fetched. It uses
//! the `oracle` client itself, because the reader in `datafusion-table-providers` cuts a
//! decimal to the digits of its column without an error, leaves out a column it can't read and
//! makes room for 100,000 rows at once.
//!
//! The client loads Oracle's own libraries (Instant Client) when it first connects, so a build
//! needs none.

use super::{DatabaseType, Form, ServerUrl};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "oracle",
    title: "Oracle",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "oracle")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "oracle"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["oracle"],
    default_port: 1521,
    ssl_modes: &["disable", "verify-full"],
    root_cert: false,
    web: false,
    cluster: false,
};

#[cfg(feature = "oracle")]
pub(crate) use read::{connect, first_line, quoted};

#[cfg(feature = "oracle")]
mod read {
    use crate::connectors::databases::shared::select::{
        self, blocking, Abilities, Column, Comparable, LibraryError, Limit,
    };
    use crate::connectors::databases::shared::select::{Pool, Rows};
    use crate::connectors::databases::Connection;
    use datafusion::arrow::array::{
        ArrayRef, BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, RecordBatch,
        RecordBatchOptions, StringBuilder, TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use datafusion::catalog::TableProvider;
    use datafusion::common::ScalarValue;
    use datafusion::error::{DataFusionError, Result};
    use datafusion::physical_plan::stream::RecordBatchReceiverStream;
    use oracle::sql_type::{OracleType, Timestamp};
    use oracle::{Connector, ResultSet, Row, RowValue};
    use std::collections::HashSet;
    use std::sync::Arc;

    const CONNECT_TIMEOUT_SECONDS: u32 = 30;
    /// The room for the rows fetched at once, which Oracle's client takes in advance for the
    /// longest value each column may hold.
    const FETCH_BYTES: usize = 32 * 1024 * 1024;
    const FETCH_ROWS: usize = 8192;
    /// A guess for a value whose type has no useful limit, such as a `CLOB`.
    const LONG_VALUE: usize = 256 * 1024;

    /// The error for a wrong user or password.
    const BAD_LOGIN: i32 = 1017;
    const NO_SUCH_TABLE: i32 = 942;
    /// ODPI-C's error for a missing client library.
    const NO_CLIENT: i32 = 1047;

    pub(super) async fn open(
        source: &str,
        kind: &str,
        name: &str,
        connection: &Connection,
    ) -> Result<Arc<dyn TableProvider>> {
        let label = select::label(source, kind, name);
        let connection = Arc::new(connection.clone());
        let server = Oracle(Arc::clone(&connection));
        let fail = |e: LibraryError| select::failure(&label, &connection.clean(&e.to_string()));
        let from = quoted(name);
        let (for_columns, table) = (server.clone(), from.clone());
        let columns = blocking(move || for_columns.columns(&table))
            .await
            .map_err(fail)?;
        Ok(select::provider(
            Box::new(server),
            Box::new(move |error| connection.clean(error)),
            Box::new(literal),
            Abilities {
                limit: Limit::Rownum,
                join_keys: false,
            },
            label,
            from,
            columns,
        ))
    }

    /// The table's name as Oracle stores one that was created without quotes. Quoted, it may
    /// also be a reserved word.
    pub(crate) fn quoted(table: &str) -> String {
        let parts = table.split('.');
        let quoted = parts.map(|part| format!("\"{}\"", part.to_ascii_uppercase()));
        quoted.collect::<Vec<_>>().join(".")
    }

    /// Every query connects anew.
    #[derive(Clone)]
    struct Oracle(Arc<Connection>);

    impl Oracle {
        fn columns(&self, from: &str) -> std::result::Result<Vec<Column>, LibraryError> {
            let connection = connect(&self.0)?;
            let described = match types(&connection, &format!("SELECT * FROM {from}")) {
                Ok(described) => described,
                Err(e) if e.oci_code() == Some(NO_SUCH_TABLE) => {
                    return Err("table not found, or this user may not see it".into());
                }
                Err(e) if e.oci_code().is_some() => return Err(first_line(&e).into()),
                Err(e) => one_by_one(&connection, from)?.ok_or_else(|| first_line(&e))?,
            };
            let names: HashSet<&str> = described.iter().map(|(name, _)| name.as_str()).collect();
            described
                .iter()
                .map(|(name, kind)| {
                    column(name, kind, &names).ok_or_else(|| unreadable(name, kind))
                })
                .collect()
        }

        fn read(&self, sql: &str) -> std::result::Result<Running, LibraryError> {
            let connection = connect(&self.0)?;
            let types = types(&connection, sql).map_err(|e| first_line(&e))?;
            let width: usize = types.iter().map(|(_, kind)| width(kind)).sum();
            let size = (FETCH_BYTES / width.max(1)).clamp(1, FETCH_ROWS);
            let fields: Vec<Field> = types
                .iter()
                .map(|(name, kind)| Field::new(name, fetched(kind), true))
                .collect();
            let rows = connection
                .statement(sql)
                .fetch_array_size(size as u32)
                .build()
                .and_then(|statement| statement.into_result_set::<Cells>(&[]))
                .map_err(|e| first_line(&e))?;
            Ok(Running {
                schema: Arc::new(Schema::new(fields)),
                size,
                rows,
            })
        }
    }

    pub(crate) fn connect(
        connection: &Connection,
    ) -> std::result::Result<oracle::Connection, LibraryError> {
        let encrypted = connection.sslmode.as_deref() != Some("disable");
        let address = address(connection, encrypted)?;
        let password = connection.password.as_deref().unwrap_or_default();
        let mut connector = Connector::new(connection.user.as_str(), password, address);
        connector.driver_name("pqflow").connect().map_err(|e| {
            let hint = match (e.oci_code(), e.dpi_code()) {
                (Some(BAD_LOGIN), _) => "\nThe user or the password is wrong",
                (_, Some(NO_CLIENT)) => {
                    "\nOracle needs Oracle Instant Client, installed where the system \
                         looks for libraries: see the Oracle section of docs/sources.md"
                }
                _ if encrypted => {
                    "\nThe connection uses TLS, which needs a port that has it and a \
                         certificate the client trusts; ?sslmode=disable turns it off"
                }
                _ => "",
            };
            format!("could not connect to the server: {}{hint}", first_line(&e)).into()
        })
    }

    /// A query whose rows are being fetched, `size` at a time.
    struct Running {
        schema: SchemaRef,
        size: usize,
        rows: ResultSet<'static, Cells>,
    }

    /// The connect descriptor, without the login.
    fn address(connection: &Connection, encrypted: bool) -> std::result::Result<String, String> {
        // Anything else could end the value it is in, and turn TLS off.
        let plain = |text: &str, more: &str| {
            text.chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c) || more.contains(c))
        };
        let Connection {
            host,
            port,
            database,
            ..
        } = connection;
        if !plain(host, ":%") {
            return Err("the host in the connection has a character a host can't have".into());
        }
        if !plain(database, "$#") {
            return Err(
                "the service name in the connection may have letters, digits, -, _, ., $ \
                        and # only"
                    .into(),
            );
        }
        let (protocol, security) = match encrypted {
            true => ("tcps", "(SECURITY=(SSL_SERVER_DN_MATCH=yes))"),
            false => ("tcp", ""),
        };
        Ok(format!(
            "(DESCRIPTION=(CONNECT_TIMEOUT={CONNECT_TIMEOUT_SECONDS})\
             (TRANSPORT_CONNECT_TIMEOUT={CONNECT_TIMEOUT_SECONDS})\
             (ADDRESS=(PROTOCOL={protocol})(HOST={host})(PORT={port}))\
             (CONNECT_DATA=(SERVICE_NAME={database})){security})"
        ))
    }

    /// An error without the link to Oracle's website that newer clients add.
    pub(crate) fn first_line(error: &oracle::Error) -> String {
        let text = error.to_string();
        let lines = text.lines().filter(|line| !line.starts_with("Help: "));
        lines.collect::<Vec<_>>().join("\n")
    }

    /// The names and types of a query's columns. It reads no row.
    fn types(
        connection: &oracle::Connection,
        sql: &str,
    ) -> oracle::Result<Vec<(String, OracleType)>> {
        let sql = format!("SELECT * FROM ({sql}) WHERE 1 = 0");
        let result = connection.query_as::<Cells>(&sql, &[])?;
        Ok(result
            .column_info()
            .iter()
            .map(|info| (info.name().to_string(), info.oracle_type().clone()))
            .collect())
    }

    /// The columns of a table with a type the client can't describe, which fails for the whole
    /// table. `None` when none is found, as for a public synonym.
    fn one_by_one(
        connection: &oracle::Connection,
        from: &str,
    ) -> std::result::Result<Option<Vec<(String, OracleType)>>, LibraryError> {
        // Identifiers, so they can be literals.
        let name = from.replace('"', "");
        let (schema, table) = match name.split_once('.') {
            Some((schema, table)) => (format!("'{schema}'"), table),
            None => (
                "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')".to_string(),
                name.as_str(),
            ),
        };
        let listing = format!(
            "SELECT column_name, data_type FROM all_tab_columns \
             WHERE (owner, table_name) IN ( \
                 SELECT {schema}, '{table}' FROM dual \
                 UNION ALL SELECT table_owner, table_name FROM all_synonyms \
                 WHERE owner = {schema} AND synonym_name = '{table}') \
             ORDER BY column_id"
        );
        let listed = connection
            .query_as::<(String, String)>(&listing, &[])
            .and_then(|rows| rows.collect::<oracle::Result<Vec<_>>>())
            .map_err(|e| first_line(&e))?;
        let mut columns = Vec::new();
        for (name, declared) in listed {
            let described = types(connection, &format!("SELECT \"{name}\" FROM {from}"));
            columns.push(match described.map(|mut columns| columns.pop()) {
                Ok(Some(column)) => column,
                _ if declared == "JSON" => (name, OracleType::Json),
                _ => return Err(unreadable(&name, &declared)),
            });
        }
        Ok((!columns.is_empty()).then_some(columns))
    }

    fn unreadable(column: &str, kind: impl std::fmt::Display) -> LibraryError {
        format!("column '{column}' has the type {kind}, which can't be read").into()
    }

    /// How a column is read; `None` for a type that can't be.
    fn column(name: &str, kind: &OracleType, names: &HashSet<&str>) -> Option<Column> {
        let quoted = format!("\"{name}\"");
        let as_is = |data_type| (data_type, quoted.clone());
        let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
        let utc = |digits: u8| {
            let (utc, digits) = (Some("UTC".into()), digits.min(9));
            let unit = if digits > 6 {
                TimeUnit::Nanosecond
            } else {
                TimeUnit::Microsecond
            };
            (
                DataType::Timestamp(unit, utc),
                format!("CAST(SYS_EXTRACT_UTC({quoted}) AS TIMESTAMP({digits}))"),
            )
        };
        let (data_type, select) = match kind {
            OracleType::Number(precision, scale) => as_is(number(*precision, *scale)?),
            OracleType::Int64 => as_is(DataType::Int64),
            OracleType::Float(_) | OracleType::BinaryDouble => as_is(DataType::Float64),
            OracleType::BinaryFloat => as_is(DataType::Float32),
            OracleType::Boolean => as_is(DataType::Boolean),
            OracleType::Date | OracleType::Timestamp(0..=6) => as_is(micros),
            OracleType::Timestamp(_) => as_is(DataType::Timestamp(TimeUnit::Nanosecond, None)),
            OracleType::TimestampTZ(digits) | OracleType::TimestampLTZ(digits) => utc(*digits),
            // Without the spaces that pad it.
            OracleType::Char(_) | OracleType::NChar(_) => {
                (DataType::Utf8, format!("RTRIM({quoted})"))
            }
            OracleType::Varchar2(_)
            | OracleType::NVarchar2(_)
            | OracleType::Long
            | OracleType::CLOB
            | OracleType::NCLOB => as_is(DataType::Utf8),
            OracleType::Rowid => (DataType::Utf8, format!("ROWIDTOCHAR({quoted})")),
            OracleType::IntervalDS(..) | OracleType::IntervalYM(_) => {
                (DataType::Utf8, format!("TO_CHAR({quoted})"))
            }
            OracleType::Xml => (
                DataType::Utf8,
                format!("XMLSERIALIZE(CONTENT {quoted} AS CLOB NO INDENT)"),
            ),
            OracleType::Json => (
                DataType::Utf8,
                format!("JSON_SERIALIZE({quoted} RETURNING CLOB)"),
            ),
            OracleType::Raw(_) | OracleType::LongRaw | OracleType::BLOB => as_is(DataType::Binary),
            _ => return None,
        };
        let comparable = matches!(
            kind,
            OracleType::Varchar2(_)
                | OracleType::NVarchar2(_)
                | OracleType::Char(_)
                | OracleType::NChar(_)
        ) || matches!(
            data_type,
            DataType::Int64 | DataType::Boolean | DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        Some(Column {
            name: folded(name, names),
            select: format!("{select} AS {quoted}"),
            filter: comparable.then(|| Comparable {
                text: data_type == DataType::Utf8,
                sql: quoted,
                slack: 0,
            }),
            data_type,
        })
    }

    /// A name without small letters is most likely one that was created without quotes, which
    /// Oracle finds in any case and DataFusion only in small letters.
    fn folded(name: &str, names: &HashSet<&str>) -> String {
        let small = name.to_ascii_lowercase();
        let quoted = name.contains(|c: char| c.is_ascii_lowercase());
        if quoted || names.contains(small.as_str()) {
            return name.to_string();
        }
        small
    }

    /// The type of a `NUMBER(precision, scale)`; precision 0 is a `NUMBER` without either.
    fn number(precision: u8, scale: i8) -> Option<DataType> {
        if precision == 0 {
            return Some(DataType::Decimal128(38, 20));
        }
        // `NUMBER(3, -2)` holds 99,900 and `NUMBER(2, 5)` 0.00099.
        let digits = match scale {
            ..0 => i16::from(precision) - i16::from(scale),
            _ => i16::from(precision.max(scale as u8)),
        };
        match (digits, scale.max(0)) {
            (..=18, 0) => Some(DataType::Int64),
            (..=38, scale) => Some(DataType::Decimal128(digits as u8, scale)),
            (..=76, scale) => Some(DataType::Decimal256(digits as u8, scale)),
            _ => None,
        }
    }

    /// The type a column of a query arrives in, before its cast to the table's.
    fn fetched(kind: &OracleType) -> DataType {
        match kind {
            OracleType::BinaryFloat => DataType::Float32,
            OracleType::BinaryDouble => DataType::Float64,
            OracleType::Boolean => DataType::Boolean,
            OracleType::Raw(_) | OracleType::LongRaw | OracleType::BLOB => DataType::Binary,
            OracleType::Date | OracleType::Timestamp(0..=6) => {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            }
            OracleType::Timestamp(_) => DataType::Timestamp(TimeUnit::Nanosecond, None),
            // Numbers too: every digit is in the text.
            _ => DataType::Utf8,
        }
    }

    /// The bytes of the longest value.
    fn width(kind: &OracleType) -> usize {
        match kind {
            OracleType::Varchar2(size)
            | OracleType::NVarchar2(size)
            | OracleType::Char(size)
            | OracleType::NChar(size)
            | OracleType::Raw(size) => 4 * *size as usize,
            OracleType::Long
            | OracleType::LongRaw
            | OracleType::CLOB
            | OracleType::NCLOB
            | OracleType::BLOB => LONG_VALUE,
            _ => 64,
        }
    }

    /// The SQL of a literal. A time without a fraction is a `DATE`, so that an index on a
    /// `DATE` column is used; Oracle makes it a `TIMESTAMP` for a column of those.
    fn literal(value: &ScalarValue, standard: String) -> Option<String> {
        match value.data_type() {
            DataType::Timestamp(..) => match standard.strip_prefix("TIMESTAMP ") {
                Some(time) if !time.contains('.') => {
                    Some(format!("TO_DATE({time}, 'YYYY-MM-DD HH24:MI:SS')"))
                }
                _ => Some(standard),
            },
            // The database's character set may not have the others, and '' is NULL.
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                (standard.is_ascii() && standard != "''").then_some(standard)
            }
            _ => Some(standard),
        }
    }

    /// One row, in the types of `fetched`.
    struct Cells(Vec<Cell>);

    enum Cell {
        Null,
        Text(String),
        Bytes(Vec<u8>),
        Single(f32),
        Double(f64),
        Bool(bool),
        Time(Timestamp),
    }

    impl RowValue for Cells {
        fn get(row: &Row) -> oracle::Result<Self> {
            fn cell<T: oracle::sql_type::FromSql>(
                row: &Row,
                i: usize,
                cell: fn(T) -> Cell,
            ) -> oracle::Result<Cell> {
                Ok(row.get::<_, Option<T>>(i)?.map_or(Cell::Null, cell))
            }
            let cells = row.column_info().iter().enumerate().map(|(i, info)| {
                match fetched(info.oracle_type()) {
                    DataType::Float32 => cell(row, i, Cell::Single),
                    DataType::Float64 => cell(row, i, Cell::Double),
                    DataType::Boolean => cell(row, i, Cell::Bool),
                    DataType::Binary => cell(row, i, Cell::Bytes),
                    DataType::Timestamp(..) => cell(row, i, Cell::Time),
                    _ => cell(row, i, Cell::Text),
                }
            });
            Ok(Self(cells.collect::<oracle::Result<_>>()?))
        }
    }

    /// Takes the cells of column `i` of every row.
    macro_rules! build {
        ($builder:expr, $rows:expr, $i:expr, $($cell:pat => $value:expr),+) => {{
            let mut builder = $builder;
            for row in $rows.iter_mut() {
                match std::mem::replace(&mut row.0[$i], Cell::Null) {
                    $($cell => builder.append_value($value),)+
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }

    fn batch(
        schema: &SchemaRef,
        mut rows: Vec<Cells>,
    ) -> std::result::Result<RecordBatch, LibraryError> {
        let mut columns = Vec::new();
        for (i, field) in schema.fields().iter().enumerate() {
            columns.push(match field.data_type() {
                DataType::Float32 => build!(Float32Builder::new(), rows, i, Cell::Single(v) => v),
                DataType::Float64 => build!(Float64Builder::new(), rows, i, Cell::Double(v) => v),
                DataType::Boolean => build!(BooleanBuilder::new(), rows, i, Cell::Bool(v) => v),
                DataType::Binary => build!(BinaryBuilder::new(), rows, i, Cell::Bytes(v) => v),
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    build!(TimestampMicrosecondBuilder::new(), rows, i, Cell::Time(t) => {
                        seconds(&t) * 1_000_000 + i64::from(t.nanosecond() / 1000)
                    })
                }
                DataType::Timestamp(..) => {
                    build!(TimestampNanosecondBuilder::new(), rows, i, Cell::Time(t) => {
                        nanoseconds(&t).ok_or_else(|| {
                            format!(
                                "column '{}' has a time in the year {}, which doesn't fit a \
                                 timestamp in nanoseconds; read a view that casts it to \
                                 TIMESTAMP(6)",
                                field.name(),
                                t.year()
                            )
                        })?
                    })
                }
                _ => build!(StringBuilder::new(), rows, i, Cell::Text(v) => v),
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &options,
        )?)
    }

    fn nanoseconds(time: &Timestamp) -> Option<i64> {
        let whole = i128::from(seconds(time)) * 1_000_000_000;
        i64::try_from(whole + i128::from(time.nanosecond())).ok()
    }

    /// Seconds since 1970.
    fn seconds(time: &Timestamp) -> i64 {
        let clock = time.hour() * 3600 + time.minute() * 60 + time.second();
        days(time.year(), time.month(), time.day()) * 86_400 + i64::from(clock)
    }

    /// Days from 1970-01-01 to a date of the Gregorian calendar, also before its time.
    fn days(year: i32, month: u32, day: u32) -> i64 {
        // Years from March, so that a leap day is the last one.
        let year = i64::from(year) - i64::from(month < 3);
        let month = i64::from((month + 9) % 12);
        let leap_days = year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
        // 719,468 days from 0000-03-01 to 1970-01-01.
        year * 365 + leap_days + (153 * month + 2) / 5 + i64::from(day) - 1 - 719_468
    }

    impl Pool for Oracle {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            let (server, sql) = (self.clone(), sql.to_string());
            Box::pin(async move {
                let mut running = blocking(move || server.read(&sql)).await?;
                let mut builder =
                    RecordBatchReceiverStream::builder(Arc::clone(&running.schema), 2);
                let tx = builder.tx();
                builder.spawn_blocking(move || loop {
                    let rows = running
                        .rows
                        .by_ref()
                        .take(running.size)
                        .collect::<oracle::Result<Vec<_>>>()
                        .map_err(|e| DataFusionError::Execution(first_line(&e)))?;
                    if rows.is_empty() {
                        return Ok(());
                    }
                    let batch = batch(&running.schema, rows).map_err(DataFusionError::External)?;
                    if tx.blocking_send(Ok(batch)).is_err() {
                        // The query was dropped, or has all the rows it needs.
                        return Ok(());
                    }
                });
                Ok(builder.build())
            })
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn counts_days_from_1970() {
            for (date, expected) in [
                ((1970, 1, 1), 0),
                ((1969, 12, 31), -1),
                ((2000, 2, 29), 11_016),
                ((2000, 3, 1), 11_017),
                ((1900, 3, 1), -25_508),
                ((1, 1, 1), -719_162),
                ((9999, 12, 31), 2_932_896),
            ] {
                assert_eq!(days(date.0, date.1, date.2), expected, "{date:?}");
            }
        }

        #[test]
        fn numbers_have_room_for_every_digit() {
            for ((precision, scale), expected) in [
                ((0, -127), Some(DataType::Decimal128(38, 20))),
                ((10, 0), Some(DataType::Int64)),
                ((19, 0), Some(DataType::Decimal128(19, 0))),
                ((38, 0), Some(DataType::Decimal128(38, 0))),
                ((10, 2), Some(DataType::Decimal128(10, 2))),
                ((2, 5), Some(DataType::Decimal128(5, 5))),
                ((3, -2), Some(DataType::Int64)),
                ((38, -10), Some(DataType::Decimal256(48, 0))),
                ((38, -84), None),
                ((5, 100), None),
            ] {
                assert_eq!(number(precision, scale), expected, "{precision}, {scale}");
            }
        }

        #[test]
        fn a_connection_cannot_add_to_the_descriptor() {
            let at = |url: &str| {
                let connection = Connection::parse(&super::super::URL, url).unwrap();
                address(&connection, true)
            };
            assert!(at("oracle://u:p@h/shop.example").unwrap().contains("tcps"));
            assert!(at("oracle://u:p@h/x)(SECURITY=(A=b)").is_err());
            assert!(at("oracle://u:p@h%29/x").is_err());
        }

        #[test]
        fn only_names_without_small_letters_are_folded() {
            let names = HashSet::from(["ID", "Name", "KEY", "key"]);
            let folded = |name| folded(name, &names);
            assert_eq!(folded("ID"), "id");
            assert_eq!(folded("Name"), "Name");
            assert_eq!(folded("KEY"), "KEY");
        }
    }
}
