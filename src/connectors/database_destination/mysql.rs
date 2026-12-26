//! Publishing to MySQL.

use super::{server_target, WritableType};
use crate::connectors::database::mysql;

pub(super) const TYPE: WritableType = WritableType {
    kind: &mysql::TYPE,
    max_name: 64,
    // MySQL ignores the case of names on some systems only.
    target: |at, table| {
        let schema = |connection: &super::Connection| connection.database.clone();
        server_target(&mysql::TYPE, at, table, schema, str::to_string)
    },
    alone: false,
    #[cfg(feature = "mysql")]
    write: Some(|to, rows| Box::pin(super::table::write_rows::<write::Mysql>(to, rows))),
    #[cfg(not(feature = "mysql"))]
    write: None,
};

/// `CREATE TABLE` and `ALTER TABLE` commit by themselves in MySQL. The library prepares every
/// statement, which `START TRANSACTION` can't be, so the transaction starts by turning off
/// `autocommit`.
#[cfg(feature = "mysql")]
mod write {
    use crate::connectors::database::mysql;
    use crate::connectors::database_destination::table::{
        groups, insert_values, next_batch, rows_of, texts, Column, Result, Writer,
    };
    use crate::connectors::database_destination::DatabaseTable;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion_table_providers::sql::db_connection_pool::dbconnection::mysqlconn::MySQLConnection;
    use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
    use std::path::Path;

    /// The most parameters of a statement.
    const MOST_VALUES: usize = 65_535;
    /// How long to wait for another publish to the same table.
    const LOCK_SECONDS: u32 = 3600;

    pub(crate) struct Mysql {
        connection: MySQLConnection,
        /// The SQL of the database's name.
        schema: String,
        table: String,
        /// Both, quoted.
        target: String,
    }

    impl Mysql {
        async fn query(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
            rows_of(self.connection.query_arrow(sql, &[], None).await?).await
        }
    }

    impl Writer for Mysql {
        const DDL_COMMITS: bool = true;

        async fn connect(to: &DatabaseTable, _: &Path) -> Result<Self> {
            let connection = mysql::connect(to.server()).await?.connect_direct().await?;
            let (schema, table) = match to.table.split_once('.') {
                Some((schema, table)) => (Some(schema), table),
                None => (None, to.table.as_str()),
            };
            let mut writer = Self {
                connection,
                schema: schema.map_or("DATABASE()".to_string(), |s| format!("'{s}'")),
                table: table.to_string(),
                target: match schema {
                    Some(schema) => format!("`{schema}`.`{table}`"),
                    None => format!("`{table}`"),
                },
            };
            // Without it MySQL may cut a value that doesn't fit its column.
            writer
                .run("SET SESSION sql_mode = 'STRICT_ALL_TABLES'")
                .await?;
            Ok(writer)
        }

        fn clean(to: &DatabaseTable, _: &Path, error: &str) -> String {
            to.server().explain(error)
        }

        fn column_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
            mysql_type(data_type, key)
        }

        async fn run(&mut self, sql: &str) -> Result<()> {
            self.connection.execute(sql, &[]).await?;
            Ok(())
        }

        async fn begin(&mut self) -> Result<()> {
            self.run("SET autocommit = 0").await
        }

        async fn comment(&mut self) -> Result<Option<Option<String>>> {
            let sql = format!(
                "SELECT CAST(table_comment AS CHAR(2048)) FROM information_schema.tables \
                 WHERE table_schema = {} AND table_name = '{}'",
                self.schema, self.table
            );
            Ok(self.query(&sql).await?.pop().and_then(|mut row| row.pop()))
        }

        /// A lock of its own name, held until the connection closes: `LOCK TABLES` would keep
        /// readers out, and an empty table has no rows to lock.
        async fn lock(&mut self) -> Result<()> {
            let sql = format!(
                "SELECT CAST(GET_LOCK(CONCAT('pqflow ', MD5(CONCAT({}, '.{}'))), {LOCK_SECONDS}) \
                 AS CHAR(10))",
                self.schema, self.table
            );
            match self.query(&sql).await?.concat().as_slice() {
                [Some(got)] if got == "1" => Ok(()),
                _ => Err("another publish to the table didn't end in time".into()),
            }
        }

        async fn columns(&mut self) -> Result<Vec<(String, String)>> {
            let sql = format!(
                "SELECT CAST(column_name AS CHAR(64)), CAST(column_type AS CHAR(200)) \
                 FROM information_schema.columns \
                 WHERE table_schema = {} AND table_name = '{}' ORDER BY ordinal_position",
                self.schema, self.table
            );
            let rows = self.query(&sql).await?.into_iter();
            Ok(rows
                .filter_map(|mut row| {
                    let declared = row.pop()??;
                    Some((row.pop()??, without_width(&declared)))
                })
                .collect())
        }

        async fn key(&mut self) -> Result<Vec<String>> {
            let sql = format!(
                "SELECT CAST(column_name AS CHAR(64)) FROM information_schema.statistics \
                 WHERE table_schema = {} AND table_name = '{}' AND index_name = 'PRIMARY'",
                self.schema, self.table
            );
            Ok(self
                .query(&sql)
                .await?
                .concat()
                .into_iter()
                .flatten()
                .collect())
        }

        async fn create(&mut self, columns: &[Column], keys: &[String], mark: &str) -> Result<()> {
            let mut parts: Vec<String> = columns.iter().map(define).collect();
            if !keys.is_empty() {
                parts.push(format!("PRIMARY KEY ({})", quoted(keys.iter())));
            }
            // InnoDB is what makes the transaction.
            let sql = format!(
                "CREATE TABLE {} ({}) ENGINE = InnoDB DEFAULT CHARACTER SET utf8mb4 COMMENT = '{}'",
                self.target,
                parts.join(", "),
                mark.replace('\\', "\\\\").replace('\'', "''")
            );
            self.run(&sql).await
        }

        async fn add(&mut self, column: &Column) -> Result<()> {
            let sql = format!("ALTER TABLE {} ADD COLUMN {}", self.target, define(column));
            self.run(&sql).await
        }

        async fn clear(&mut self) -> Result<()> {
            let sql = format!("DELETE FROM {}", self.target);
            self.run(&sql).await
        }

        async fn insert(
            &mut self,
            columns: &[Column],
            keys: &[String],
            mut rows: SendableRecordBatchStream,
        ) -> Result<u64> {
            let mut written = 0;
            while let Some(batch) = next_batch(&mut rows).await? {
                written += batch.num_rows() as u64;
                for group in groups(texts(columns, &batch)?, MOST_VALUES) {
                    let sql = insert(&self.target, columns, keys, group.len() / columns.len());
                    let values: Vec<_> = group.iter().map(|v| v as _).collect();
                    self.connection.execute(&sql, &values).await?;
                }
            }
            Ok(written)
        }
    }

    fn insert(target: &str, columns: &[Column], keys: &[String], rows: usize) -> String {
        let mut sql = format!(
            "INSERT INTO {target} ({}) VALUES {}",
            quoted(columns.iter().map(|c| &c.name)),
            insert_values(columns, rows, |column, _| match &column.arrow {
                // Arrow prints bytes as bare hex.
                DataType::Binary => "UNHEX(?)".to_string(),
                // An older MySQL doesn't read the `Z` of UTC.
                DataType::Timestamp(_, Some(_)) => "TRIM(TRAILING 'Z' FROM ?)".to_string(),
                _ => "?".to_string(),
            })
        );
        if !keys.is_empty() {
            let set: Vec<String> = columns
                .iter()
                .map(|c| format!("{0} = VALUES({0})", quote(&c.name)))
                .collect();
            sql.push_str(&format!(" ON DUPLICATE KEY UPDATE {}", set.join(", ")));
        }
        sql
    }

    /// A text in a key has a length, and compares byte for byte: MySQL's default takes `a` and
    /// `A` for one key.
    const KEY_TEXT: &str = "varchar(255)";

    fn define(column: &Column) -> String {
        let more = match column.declared.as_str() {
            KEY_TEXT => " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin",
            _ => "",
        };
        format!("{} {}{more}", quote(&column.name), column.declared)
    }

    /// An older MySQL prints a whole number's type with a display width, `bigint(20)`.
    fn without_width(declared: &str) -> String {
        match declared.split_once('(') {
            Some((base @ ("smallint" | "int" | "bigint"), rest)) => {
                let after = rest.split_once(')').map_or("", |(_, after)| after);
                format!("{base}{after}")
            }
            _ => declared.to_string(),
        }
    }

    /// The MySQL type of a column, and the Arrow type whose text it reads.
    fn mysql_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
        let micros =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
        let (declared, arrow) = match data_type {
            DataType::Boolean => ("tinyint(1)", DataType::Int8),
            DataType::Int8 | DataType::UInt8 | DataType::Int16 => ("smallint", DataType::Int16),
            DataType::UInt16 | DataType::Int32 => ("int", DataType::Int32),
            DataType::UInt32 | DataType::Int64 => ("bigint", DataType::Int64),
            DataType::UInt64 => ("bigint unsigned", DataType::UInt64),
            DataType::Float16 | DataType::Float32 => ("float", DataType::Float32),
            DataType::Float64 => ("double", DataType::Float64),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                (if key { KEY_TEXT } else { "longtext" }, DataType::Utf8)
            }
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => (
                if key { "varbinary(255)" } else { "longblob" },
                DataType::Binary,
            ),
            DataType::Date32 | DataType::Date64 => ("date", DataType::Date32),
            // In UTC. A `timestamp` ends in 2038.
            DataType::Timestamp(_, zone) => ("datetime(6)", micros(zone.as_ref().map(|_| "UTC"))),
            DataType::Time32(_) | DataType::Time64(_) => {
                ("time(6)", DataType::Time64(TimeUnit::Microsecond))
            }
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s)
                if *p <= 65 && (0..=30).contains(s) =>
            {
                return Some((format!("decimal({p},{s})"), data_type.clone()))
            }
            DataType::Dictionary(_, value) => return mysql_type(value, key),
            _ => return None,
        };
        Some((declared.to_string(), arrow))
    }

    fn quote(name: &str) -> String {
        format!("`{}`", name.replace('`', "``"))
    }

    fn quoted<'a>(names: impl Iterator<Item = &'a String>) -> String {
        names.map(|n| quote(n)).collect::<Vec<_>>().join(", ")
    }
}
