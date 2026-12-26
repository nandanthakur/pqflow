//! MySQL: the connection, and how each column type is selected and compared.

use super::{DatabaseType, Form, ServerUrl};

pub(crate) const TYPE: DatabaseType = DatabaseType {
    name: "mysql",
    title: "MySQL",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "mysql")]
        open: Some(|source, table, connection| {
            Box::pin(super::shared::server::open(
                read::Mysql(connection.clone()),
                TYPE.name,
                source,
                table,
            ))
        }),
        #[cfg(not(feature = "mysql"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["mysql"],
    default_port: 3306,
    ssl_modes: &["disabled", "preferred", "required"],
    root_cert: true,
    web: false,
    cluster: false,
};

#[cfg(feature = "mysql")]
pub(crate) use read::connect;

#[cfg(feature = "mysql")]
mod read {
    use crate::connectors::databases::shared::select::{Column, Comparable, LibraryError, Pool};
    use crate::connectors::databases::shared::server::{self, decimal, Server};
    use crate::connectors::databases::Connection;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion_table_providers::sql::db_connection_pool::mysqlpool::MySQLConnectionPool;
    use datafusion_table_providers::util::secrets::to_secret_map;
    use std::collections::HashMap;

    pub(super) struct Mysql(pub(super) Connection);

    impl Server for Mysql {
        async fn connect(&mut self) -> Result<Box<dyn Pool>, LibraryError> {
            Ok(server::pool(connect(&self.0).await?))
        }

        fn clean(&self, error: &str) -> String {
            self.0.explain(error)
        }

        fn quoted(&self, schema: Option<&str>, table: &str) -> String {
            match schema {
                Some(schema) => format!("`{schema}`.`{table}`"),
                None => format!("`{table}`"),
            }
        }

        fn columns_sql(&self, schema: Option<&str>, table: &str) -> String {
            let schema = schema.map_or("DATABASE()".to_string(), |s| format!("'{s}'"));
            format!(
                "SELECT CAST(column_name AS CHAR(64)), CAST(column_type AS CHAR(200)) \
                 FROM information_schema.columns \
                 WHERE table_schema = {schema} AND table_name = '{table}' ORDER BY ordinal_position"
            )
        }

        fn join_keys(&self) -> bool {
            true
        }

        // `None` for geometry.
        fn column(&self, name: &str, declared: &str) -> Option<Column> {
            let declared = declared.to_ascii_lowercase();
            let quoted = format!("`{}`", name.replace('`', "``"));
            let base = declared.split(['(', ' ']).next().unwrap_or_default();
            let unsigned = declared.contains("unsigned");
            // With a length: without one MySQL answers in a type the library can't decode.
            let printed = format!("CAST({quoted} AS CHAR(100))");
            let (data_type, select, filter) = match base {
                "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => {
                    let data_type = match (base, unsigned) {
                        ("tinyint", false) => DataType::Int8,
                        ("tinyint", true) => DataType::UInt8,
                        ("smallint", false) => DataType::Int16,
                        ("smallint", true) => DataType::UInt16,
                        ("mediumint", _) | ("int", false) => DataType::Int32,
                        ("int", true) => DataType::UInt32,
                        (_, false) => DataType::Int64,
                        (_, true) => DataType::UInt64,
                    };
                    (data_type, quoted.clone(), true)
                }
                "year" => (DataType::Int16, quoted.clone(), false),
                "bit" => (
                    DataType::UInt64,
                    format!("CAST({quoted} AS UNSIGNED)"),
                    false,
                ),
                "float" => (DataType::Float32, quoted.clone(), false),
                "double" => (DataType::Float64, quoted.clone(), false),
                "decimal" => {
                    let digits = declared.split_once('(')?.1.split_once(')')?.0;
                    let (precision, scale) = digits.split_once(',')?;
                    (decimal(precision, scale)?, printed, false)
                }
                // The library reads the zero date as NULL.
                "date" => (DataType::Date32, quoted.clone(), true),
                "datetime" | "timestamp" => (
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    quoted.clone(),
                    true,
                ),
                "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
                    (DataType::Utf8, quoted.clone(), true)
                }
                "enum" | "set" | "json" => (DataType::Utf8, quoted.clone(), false),
                "time" => (DataType::Utf8, printed, false),
                "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
                    (DataType::Binary, quoted.clone(), false)
                }
                _ => return None,
            };
            Some(Column {
                name: name.to_string(),
                select: format!("{select} AS {quoted}"),
                filter: filter.then(|| Comparable {
                    text: data_type == DataType::Utf8,
                    sql: quoted,
                    slack: 0,
                }),
                data_type,
            })
        }
    }

    pub(crate) async fn connect(
        connection: &Connection,
    ) -> Result<MySQLConnectionPool, LibraryError> {
        let mut params = HashMap::from([
            ("host".to_string(), connection.host.clone()),
            ("tcp_port".to_string(), connection.port.to_string()),
            ("user".to_string(), connection.user.clone()),
            ("db".to_string(), connection.database.clone()),
            // Nothing is kept open between queries.
            ("pool_min".to_string(), "0".to_string()),
            ("pool_max".to_string(), "10".to_string()),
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
        Ok(MySQLConnectionPool::new(to_secret_map(params)).await?)
    }
}
