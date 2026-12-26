//! Microsoft SQL Server and Azure SQL: the connection, and how each column type is selected
//! and compared. The library rewrites the shared `SELECT` to T-SQL (`LIMIT` to `TOP`).

use super::{DatabaseType, Form, ServerUrl};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "mssql",
    title: "SQL Server",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "mssql")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::Mssql(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "mssql"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["mssql"],
    default_port: 1433,
    ssl_modes: &["disable", "require", "verify-full"],
    root_cert: true,
    web: false,
    cluster: false,
};

#[cfg(feature = "mssql")]
pub(crate) use read::connect;

#[cfg(feature = "mssql")]
mod read {
    use crate::connectors::databases::shared::select::{Column, Comparable, LibraryError, Pool};
    use crate::connectors::databases::shared::server::{self, decimal, Server};
    use crate::connectors::databases::Connection;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::common::ScalarValue;
    use datafusion_table_providers::sql::db_connection_pool::mssqlpool::MsSqlConnectionPool;
    use datafusion_table_providers::util::secrets::to_secret_map;
    use std::collections::HashMap;

    /// `datetime2` and `datetimeoffset` hold 100 ns, and what is read is cut to 1 µs.
    const CUT: i64 = 1;
    /// A `datetime` holds 1/300 s and is read as SQL Server prints it, rounded to 1 ms.
    const ROUNDED: i64 = 1000;

    pub(super) struct Mssql(pub(super) Connection);

    impl Server for Mssql {
        async fn connect(&mut self) -> Result<Box<dyn Pool>, LibraryError> {
            Ok(server::pool(connect(&self.0).await?))
        }

        fn clean(&self, error: &str) -> String {
            self.0.explain(error)
        }

        fn quoted(&self, schema: Option<&str>, table: &str) -> String {
            match schema {
                Some(schema) => format!("[{schema}].[{table}]"),
                None => format!("[{table}]"),
            }
        }

        fn columns_sql(&self, schema: Option<&str>, table: &str) -> String {
            // The system type below an alias type; a CLR type (240) has only its own name.
            format!(
                "SELECT c.name, CASE WHEN t.name IN ('decimal', 'numeric') \
                 THEN CONCAT(t.name, '(', c.precision, ',', c.scale, ')') ELSE t.name END \
                 FROM sys.columns c JOIN sys.types t ON t.user_type_id = \
                 CASE WHEN c.system_type_id = 240 THEN c.user_type_id ELSE c.system_type_id END \
                 WHERE c.object_id = OBJECT_ID('{}') ORDER BY c.column_id",
                self.quoted(schema, table)
            )
        }

        fn column(&self, name: &str, declared: &str) -> Option<Column> {
            // Not in brackets: the library's rewrite would lose the escape of a `]`.
            let quoted = format!("\"{}\"", name.replace('"', "\"\""));
            let (base, arguments) = match declared.split_once('(') {
                Some((base, rest)) => (base, rest.strip_suffix(')')?),
                None => (declared, ""),
            };
            // As text where the library would guess a type from the first rows, or go
            // through a float.
            let printed = format!("CONVERT(varchar(50), {quoted})");
            let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
            let exact = Some(0);
            let (data_type, select, filter) = match base {
                "bit" => (DataType::Boolean, quoted.clone(), exact),
                "tinyint" => (DataType::UInt8, quoted.clone(), exact),
                "smallint" => (DataType::Int16, quoted.clone(), exact),
                "int" => (DataType::Int32, quoted.clone(), exact),
                "bigint" => (DataType::Int64, quoted.clone(), exact),
                "real" => (DataType::Float32, quoted.clone(), None),
                "float" => (DataType::Float64, quoted.clone(), None),
                "decimal" | "numeric" => {
                    let (precision, scale) = arguments.split_once(',')?;
                    (decimal(precision, scale)?, printed, None)
                }
                // Style 2 prints all four decimals.
                "money" | "smallmoney" => (
                    DataType::Decimal128(if base == "money" { 19 } else { 10 }, 4),
                    format!("CONVERT(varchar(50), {quoted}, 2)"),
                    None,
                ),
                "date" => (DataType::Date32, quoted.clone(), exact),
                "smalldatetime" => (timestamp, quoted.clone(), exact),
                "datetime" => (
                    timestamp,
                    format!("CAST({quoted} AS datetime2(3))"),
                    Some(ROUNDED),
                ),
                // The library turns the offset into UTC.
                "datetime2" | "datetimeoffset" => (timestamp, quoted.clone(), Some(CUT)),
                "varchar" | "nvarchar" => (DataType::Utf8, quoted.clone(), exact),
                // Without the spaces that pad it.
                "char" | "nchar" => (DataType::Utf8, format!("RTRIM({quoted})"), exact),
                "text" | "ntext" | "xml" | "uniqueidentifier" => {
                    (DataType::Utf8, quoted.clone(), None)
                }
                "time" => (DataType::Utf8, printed, None),
                "binary" | "varbinary" | "image" | "timestamp" => {
                    (DataType::Binary, quoted.clone(), None)
                }
                _ => return None,
            };
            Some(Column {
                name: name.to_string(),
                select: format!("{select} AS {quoted}"),
                filter: filter.map(|slack| Comparable {
                    text: data_type == DataType::Utf8,
                    sql: quoted,
                    slack,
                }),
                data_type,
            })
        }

        fn literal(&self, value: &ScalarValue, standard: String) -> Option<String> {
            Some(match value.data_type() {
                DataType::Boolean => if standard == "true" { "1" } else { "0" }.to_string(),
                DataType::Date32 => format!("CAST({} AS date)", standard.strip_prefix("DATE ")?),
                DataType::Timestamp(..) => format!(
                    "CAST({} AS datetime2(6))",
                    standard.strip_prefix("TIMESTAMP ")?
                ),
                // Without the N, letters outside the database's code page are replaced.
                _ if standard.starts_with('\'') && !standard.is_ascii() => format!("N{standard}"),
                _ => standard,
            })
        }
    }

    pub(crate) async fn connect(
        connection: &Connection,
    ) -> Result<MsSqlConnectionPool, LibraryError> {
        let mode = connection.sslmode.as_deref().unwrap_or("verify-full");
        if connection.sslrootcert.is_some() && mode != "verify-full" {
            return Err("sslrootcert needs sslmode=verify-full, which is the default".into());
        }
        let mut params = HashMap::from([
            ("host".to_string(), connection.host.clone()),
            ("port".to_string(), connection.port.to_string()),
            ("database".to_string(), connection.database.clone()),
            ("user".to_string(), connection.user.clone()),
            (
                "password".to_string(),
                connection.password.clone().unwrap_or_default(),
            ),
            ("application_name".to_string(), "pqflow".to_string()),
            (
                "encrypt".to_string(),
                if mode == "disable" { "off" } else { "true" }.to_string(),
            ),
            (
                "trust_server_certificate".to_string(),
                (mode == "require").to_string(),
            ),
        ]);
        if let Some(ca) = &connection.sslrootcert {
            params.insert("trust_cert_ca".to_string(), ca.clone());
        }
        Ok(MsSqlConnectionPool::new(to_secret_map(params)).await?)
    }
}
