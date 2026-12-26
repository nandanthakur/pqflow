//! Publishing to SQL Server.

use super::{server_target, WritableType};
use crate::connectors::databases::mssql;

pub(super) const TYPE: WritableType = WritableType {
    kind: &mssql::TYPE,
    max_name: 128,
    target: |at, table| {
        let schema = |_: &super::Connection| "dbo".to_string();
        server_target(&mssql::TYPE, at, table, schema, str::to_ascii_lowercase)
    },
    alone: false,
    #[cfg(feature = "mssql")]
    write: Some(|to, rows| {
        Box::pin(crate::connectors::databases::shared::replace::write_rows::<
            write::Mssql,
        >(to, rows))
    }),
    #[cfg(not(feature = "mssql"))]
    write: None,
};

/// The mark is the extended property that tools show as the table's description. Readers wait
/// for a publish to end, unless the database has `READ_COMMITTED_SNAPSHOT` on.
#[cfg(feature = "mssql")]
mod write {
    use crate::connectors::databases::destination::DatabaseTable;
    use crate::connectors::databases::mssql;
    use crate::connectors::databases::shared::replace::{
        groups, insert_values, next_batch, texts, Column, Result, Writer,
    };
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion_table_providers::mssql::conn::{MsSqlConnection, MsSqlParameter};
    use std::path::Path;

    /// The most parameters of a statement is 2,100, of which the client takes some.
    const MOST_VALUES: usize = 2_000;

    pub(crate) struct Mssql {
        connection: MsSqlConnection,
        table: String,
        /// The table with its schema, if it was given one, quoted.
        target: String,
    }

    impl Mssql {
        async fn query(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
            let mut client = self.connection.conn.lock().await;
            let rows = client.query(sql, &[]).await?.into_first_result().await?;
            rows.iter()
                .map(|row| {
                    let cells = (0..row.len()).map(|i| {
                        let cell: Option<&str> = row.try_get(i)?;
                        Ok(cell.map(str::to_string))
                    });
                    cells.collect()
                })
                .collect()
        }
    }

    impl Writer for Mssql {
        async fn connect(to: &DatabaseTable, _: &Path) -> Result<Self> {
            let quoted: Vec<String> = to.table.split('.').map(quote).collect();
            Ok(Self {
                connection: mssql::connect(to.server()).await?.connect_direct().await?,
                table: to.table.rsplit('.').next().unwrap_or_default().to_string(),
                target: quoted.join("."),
            })
        }

        fn clean(to: &DatabaseTable, _: &Path, error: &str) -> String {
            to.server().explain(error)
        }

        fn column_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
            mssql_type(data_type, key)
        }

        async fn run(&mut self, sql: &str) -> Result<()> {
            self.connection.execute_raw(sql, &[]).await?;
            Ok(())
        }

        async fn begin(&mut self) -> Result<()> {
            Ok(self
                .connection
                .conn
                .lock()
                .await
                .begin_transaction()
                .await?)
        }

        async fn commit(&mut self) -> Result<()> {
            Ok(self
                .connection
                .conn
                .lock()
                .await
                .commit_transaction()
                .await?)
        }

        async fn rollback(&mut self) -> Result<()> {
            Ok(self
                .connection
                .conn
                .lock()
                .await
                .rollback_transaction()
                .await?)
        }

        async fn comment(&mut self) -> Result<Option<Option<String>>> {
            let sql = format!(
                "SELECT CAST(p.value AS nvarchar(4000)) FROM sys.objects o \
                 LEFT JOIN sys.extended_properties p ON p.class = 1 AND p.major_id = o.object_id \
                 AND p.minor_id = 0 AND p.name = N'MS_Description' \
                 WHERE o.object_id = OBJECT_ID(N'{}')",
                self.target
            );
            Ok(self.query(&sql).await?.pop().and_then(|mut row| row.pop()))
        }

        /// A lock of its own name, because one on the table would keep readers out.
        async fn lock(&mut self) -> Result<()> {
            let sql = format!(
                "DECLARE @name nvarchar(255) = CONCAT(N'pqflow ', OBJECT_ID(N'{}')); \
                 EXEC sys.sp_getapplock @Resource = @name, @LockMode = 'Exclusive', \
                 @LockOwner = 'Transaction', @LockTimeout = -1",
                self.target
            );
            self.run(&sql).await
        }

        async fn columns(&mut self) -> Result<Vec<(String, String)>> {
            let sql = format!(
                "SELECT CAST(c.name AS nvarchar(128)), CAST(CASE \
                 WHEN t.name IN ('decimal', 'numeric') \
                 THEN CONCAT(t.name, '(', c.precision, ',', c.scale, ')') \
                 WHEN t.name IN ('datetime2', 'datetimeoffset', 'time') \
                 THEN CONCAT(t.name, '(', c.scale, ')') \
                 WHEN t.name IN ('nvarchar', 'varbinary') THEN CONCAT(t.name, '(', \
                 CASE WHEN c.max_length = -1 THEN 'max' WHEN t.name = 'nvarchar' \
                 THEN CAST(c.max_length / 2 AS varchar(10)) \
                 ELSE CAST(c.max_length AS varchar(10)) END, ')') \
                 ELSE t.name END AS nvarchar(200)) \
                 FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id \
                 WHERE c.object_id = OBJECT_ID(N'{}') ORDER BY c.column_id",
                self.target
            );
            let rows = self.query(&sql).await?.into_iter();
            Ok(rows
                .filter_map(|mut row| {
                    let declared = row.pop()??;
                    Some((row.pop()??, declared))
                })
                .collect())
        }

        async fn key(&mut self) -> Result<Vec<String>> {
            let sql = format!(
                "SELECT CAST(c.name AS nvarchar(128)) FROM sys.indexes i \
                 JOIN sys.index_columns x ON x.object_id = i.object_id AND x.index_id = i.index_id \
                 JOIN sys.columns c ON c.object_id = x.object_id AND c.column_id = x.column_id \
                 WHERE i.is_primary_key = 1 AND i.object_id = OBJECT_ID(N'{}')",
                self.target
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
            let mut parts: Vec<String> = columns
                .iter()
                .map(|column| match keys.contains(&column.name) {
                    true => format!("{} NOT NULL", define(column)),
                    false => format!("{} NULL", define(column)),
                })
                .collect();
            if !keys.is_empty() {
                parts.push(format!("PRIMARY KEY ({})", quoted(keys.iter())));
            }
            let (target, table) = (self.target.clone(), self.table.clone());
            self.run(&format!("CREATE TABLE {target} ({})", parts.join(", ")))
                .await?;
            let sql = format!(
                "DECLARE @schema sysname = OBJECT_SCHEMA_NAME(OBJECT_ID(N'{target}')); \
                 EXEC sys.sp_addextendedproperty @name = N'MS_Description', @value = N'{}', \
                 @level0type = N'SCHEMA', @level0name = @schema, \
                 @level1type = N'TABLE', @level1name = N'{table}'",
                mark.replace('\'', "''")
            );
            self.run(&sql).await
        }

        async fn add(&mut self, column: &Column) -> Result<()> {
            let sql = format!("ALTER TABLE {} ADD {} NULL", self.target, define(column));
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
                    let values: Vec<MsSqlParameter> = group
                        .into_iter()
                        .map(|value| MsSqlParameter::String(value.map(Into::into)))
                        .collect();
                    self.connection.execute_raw(&sql, &values).await?;
                }
            }
            Ok(written)
        }
    }

    fn insert(target: &str, columns: &[Column], keys: &[String], rows: usize) -> String {
        let names = quoted(columns.iter().map(|c| &c.name));
        let values = insert_values(columns, rows, |column, i| match column.arrow {
            // Arrow prints bytes as bare hex.
            DataType::Binary => format!("CONVERT({}, @P{}, 2)", column.declared, i + 1),
            _ => format!("CAST(@P{} AS {})", i + 1, column.declared),
        });
        if keys.is_empty() {
            return format!("INSERT INTO {target} ({names}) VALUES {values}");
        }
        // SQL Server ignores spaces at the end when it compares. The length keeps `a` and `a `
        // apart here, so that the primary key refuses the second instead of losing the first.
        let on: Vec<String> = keys
            .iter()
            .map(|k| quote(k))
            .map(|k| format!("t.{k} = s.{k} AND DATALENGTH(t.{k}) = DATALENGTH(s.{k})"))
            .collect();
        let set: Vec<String> = columns
            .iter()
            .filter(|c| !keys.contains(&c.name))
            .map(|c| format!("{0} = s.{0}", quote(&c.name)))
            .collect();
        let update = match set.is_empty() {
            true => String::new(),
            false => format!(" WHEN MATCHED THEN UPDATE SET {}", set.join(", ")),
        };
        let new: Vec<String> = columns
            .iter()
            .map(|c| format!("s.{}", quote(&c.name)))
            .collect();
        format!(
            "MERGE INTO {target} WITH (HOLDLOCK) AS t USING (VALUES {values}) AS s ({names}) \
             ON {}{update} WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({});",
            on.join(" AND "),
            new.join(", ")
        )
    }

    /// A text in a key has a length, which its index needs, and compares byte for byte: the
    /// default takes `a` and `A` for one key.
    const KEY_TEXT: &str = "nvarchar(450)";

    fn define(column: &Column) -> String {
        let more = match column.declared.as_str() {
            KEY_TEXT => " COLLATE Latin1_General_100_BIN2",
            _ => "",
        };
        format!("{} {}{more}", quote(&column.name), column.declared)
    }

    /// The SQL Server type of a column, and the Arrow type whose text it reads.
    fn mssql_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
        let micros =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
        let (declared, arrow) = match data_type {
            DataType::Boolean => ("bit", DataType::Boolean),
            DataType::Int8 | DataType::UInt8 | DataType::Int16 => ("smallint", DataType::Int16),
            DataType::UInt16 | DataType::Int32 => ("int", DataType::Int32),
            DataType::UInt32 | DataType::Int64 => ("bigint", DataType::Int64),
            DataType::UInt64 => ("decimal(20,0)", DataType::UInt64),
            DataType::Float16 | DataType::Float32 => ("real", DataType::Float32),
            DataType::Float64 => ("float", DataType::Float64),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                (if key { KEY_TEXT } else { "nvarchar(max)" }, DataType::Utf8)
            }
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => (
                if key {
                    "varbinary(900)"
                } else {
                    "varbinary(max)"
                },
                DataType::Binary,
            ),
            DataType::Date32 | DataType::Date64 => ("date", DataType::Date32),
            DataType::Timestamp(_, None) => ("datetime2(6)", micros(None)),
            DataType::Timestamp(_, Some(_)) => ("datetimeoffset(6)", micros(Some("UTC"))),
            DataType::Time32(_) | DataType::Time64(_) => {
                ("time(6)", DataType::Time64(TimeUnit::Microsecond))
            }
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s)
                if *p <= 38 && *s >= 0 =>
            {
                return Some((format!("decimal({p},{s})"), data_type.clone()))
            }
            DataType::Dictionary(_, value) => return mssql_type(value, key),
            _ => return None,
        };
        Some((declared.to_string(), arrow))
    }

    fn quote(name: &str) -> String {
        format!("[{}]", name.replace(']', "]]"))
    }

    fn quoted<'a>(names: impl Iterator<Item = &'a String>) -> String {
        names.map(|n| quote(n)).collect::<Vec<_>>().join(", ")
    }
}
