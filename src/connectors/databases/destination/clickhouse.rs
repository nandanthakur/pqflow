//! Publishing to ClickHouse.

use super::{database_target, WritableType};
use crate::connectors::databases::clickhouse;

pub(super) const TYPE: WritableType = WritableType {
    kind: &clickhouse::TYPE,
    // A table's name is a file's, and the second table's is longer.
    max_name: 128,
    target: |at, table| database_target(&clickhouse::TYPE, at, table),
    alone: false,
    #[cfg(feature = "clickhouse")]
    write: Some(|to, rows| {
        Box::pin(crate::connectors::databases::shared::swap::write_rows::<
            write::ClickHouse,
        >(to, rows))
    }),
    #[cfg(not(feature = "clickhouse"))]
    write: None,
};

/// The rows go over HTTP in Arrow's own format, and `EXCHANGE TABLES` puts them in place.
#[cfg(feature = "clickhouse")]
mod write {
    use crate::connectors::databases::clickhouse::{clean, client, described};
    use crate::connectors::databases::destination::DatabaseTable;
    use crate::connectors::databases::shared::replace::{
        added, check_key, next_batch, strict_cast, Column, Result,
    };
    use crate::connectors::databases::shared::swap::Swapper;
    use crate::util::sql::quote_literal;
    use clickhouse::Client;
    use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
    use datafusion::arrow::compute::{max, min};
    use datafusion::arrow::datatypes::{
        DataType, Date32Type, Field, Schema, TimeUnit, TimestampMicrosecondType,
    };
    use datafusion::arrow::ipc::writer::StreamWriter;
    use datafusion::execution::SendableRecordBatchStream;
    use std::sync::Arc;

    /// The engines of a database that can exchange two tables.
    const ENGINES: [&str; 3] = ["Atomic", "Replicated", "Shared"];
    const TIMESTAMP: &str = "DateTime64(6, 'UTC')";
    /// The days since 1970 that `Date32` and `DateTime64` hold: the years 1900 to 2299.
    const DAYS: std::ops::Range<i64> = -25_567..120_530;
    const DAY_MICROS: i64 = 86_400_000_000;

    pub(crate) struct ClickHouse {
        client: Client,
        database: String,
        table: String,
    }

    impl ClickHouse {
        async fn run(&self, sql: &str) -> Result<()> {
            // `query` would read a `?` in a column's name as a value to fill in.
            self.client
                .query_raw(sql)
                .execute()
                .await
                .map_err(described)
        }

        fn quoted(&self, table: &str) -> String {
            format!("`{}`.`{table}`", self.database)
        }

        /// The columns of the table that this publish replaces, checked against the model's.
        async fn new_columns<'a>(
            &self,
            columns: &'a [Column],
            keys: &[String],
        ) -> Result<Vec<&'a Column>> {
            let sql = "SELECT name, type, is_in_sorting_key FROM system.columns \
                       WHERE database = ? AND table = ? ORDER BY position";
            let found: Vec<(String, String, u8)> = self
                .client
                .query(sql)
                .bind(self.database.as_str())
                .bind(self.table.as_str())
                .fetch_all()
                .await
                .map_err(described)?;
            let key = found.iter().filter(|(_, _, key)| *key == 1);
            check_key(key.map(|(name, ..)| name.clone()).collect(), keys)?;
            let found: Vec<_> = found.into_iter().map(|(name, t, _)| (name, t)).collect();
            Ok(added(columns, &found)?)
        }
    }

    impl Swapper for ClickHouse {
        async fn connect(to: &DatabaseTable) -> Result<Self> {
            let connection = to.server();
            let (database, table) = match to.table.split_once('.') {
                Some((database, table)) => (database, table),
                None => (connection.database.as_str(), to.table.as_str()),
            };
            // A server may be set to answer before the rows are written.
            let client = client(connection).with_setting("async_insert", "0");
            let engine: Option<String> = client
                .query("SELECT engine FROM system.databases WHERE name = ?")
                .bind(database)
                .fetch_optional()
                .await
                .map_err(described)?;
            match engine {
                None => return Err(format!("there is no database '{database}'").into()),
                Some(engine) if !ENGINES.contains(&engine.as_str()) => {
                    return Err(format!(
                        "the database '{database}' has the engine {engine}, which can't exchange \
                         two tables; publish to one with the engine Atomic"
                    )
                    .into())
                }
                Some(_) => {}
            }
            Ok(Self {
                client,
                database: database.to_string(),
                table: table.to_string(),
            })
        }

        fn clean(to: &DatabaseTable, error: &str) -> String {
            clean(to.server(), error)
        }

        fn table(&self) -> &str {
            &self.table
        }

        fn column_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
            let (declared, arrow) = clickhouse_type(data_type)?;
            // The sorting key takes no NULL, and neither does a `unique_key`.
            let declared = match key {
                true => declared,
                false => format!("Nullable({declared})"),
            };
            Some((declared, arrow))
        }

        async fn marks(&mut self, prefix: &str) -> Result<Vec<(String, Option<String>)>> {
            let found: Vec<(String, String)> = self
                .client
                .query(
                    "SELECT name, comment FROM system.tables \
                     WHERE database = ? AND startsWith(name, ?)",
                )
                .bind(self.database.as_str())
                .bind(prefix)
                .fetch_all()
                .await
                .map_err(described)?;
            Ok(found.into_iter().map(|(n, c)| (n, Some(c))).collect())
        }

        async fn create(
            &mut self,
            second: &str,
            columns: &[Column],
            keys: &[String],
            mark: &str,
            replaces: bool,
        ) -> Result<()> {
            let (second, mark) = (self.quoted(second), quote_literal(mark));
            if !replaces {
                let define: Vec<String> = columns.iter().map(define).collect();
                let keys: Vec<String> = keys.iter().map(|key| quoted(key)).collect();
                return self
                    .run(&format!(
                        "CREATE TABLE {second} ({}) ENGINE = MergeTree ORDER BY tuple({}) \
                         COMMENT {mark}",
                        define.join(", "),
                        keys.join(", ")
                    ))
                    .await;
            }
            let new = self.new_columns(columns, keys).await?;
            let table = self.quoted(&self.table);
            self.run(&format!("CREATE TABLE {second} AS {table} COMMENT {mark}"))
                .await?;
            for column in new {
                let define = define(column);
                self.run(&format!("ALTER TABLE {second} ADD COLUMN {define}"))
                    .await?;
            }
            Ok(())
        }

        async fn insert(
            &mut self,
            second: &str,
            columns: &[Column],
            keys: &[String],
            mut rows: SendableRecordBatchStream,
        ) -> Result<u64> {
            let fields = columns
                .iter()
                .map(|c| Field::new(&c.name, c.arrow.clone(), !keys.contains(&c.name)));
            let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
            let names: Vec<String> = columns.iter().map(|c| quoted(&c.name)).collect();
            let mut request = self.client.insert_formatted_with(format!(
                "INSERT INTO {} ({}) FORMAT ArrowStream",
                self.quoted(second),
                names.join(", ")
            ));
            let mut stream = StreamWriter::try_new(Vec::new(), &schema)?;
            let mut written = 0;
            while let Some(batch) = next_batch(&mut rows).await? {
                let arrays = columns.iter().zip(batch.columns());
                let arrays = arrays
                    .map(|(column, array)| in_range(column, strict_cast(array, &column.arrow)?))
                    .collect::<Result<Vec<_>>>()?;
                stream.write(&RecordBatch::try_new(Arc::clone(&schema), arrays)?)?;
                let bytes = std::mem::take(stream.get_mut());
                request.send(bytes.into()).await.map_err(described)?;
                written += batch.num_rows() as u64;
            }
            stream.finish()?;
            let rest = std::mem::take(stream.get_mut());
            request.send(rest.into()).await.map_err(described)?;
            request.end().await.map_err(described)?;
            Ok(written)
        }

        async fn swap(&mut self, second: &str, replaces: bool) -> Result<()> {
            let (table, quoted) = (self.quoted(&self.table), self.quoted(second));
            if !replaces {
                return self.run(&format!("RENAME TABLE {quoted} TO {table}")).await;
            }
            self.run(&format!("EXCHANGE TABLES {quoted} AND {table}"))
                .await?;
            self.drop(second).await
        }

        async fn drop(&mut self, table: &str) -> Result<()> {
            let table = self.quoted(table);
            self.run(&format!("DROP TABLE IF EXISTS {table}")).await
        }
    }

    fn quoted(name: &str) -> String {
        format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
    }

    fn define(column: &Column) -> String {
        format!("{} {}", quoted(&column.name), column.declared)
    }

    /// ClickHouse would move a date it can't hold to the nearest that it can.
    fn in_range(column: &Column, array: ArrayRef) -> Result<ArrayRef> {
        let (lowest, highest) = match array.data_type() {
            DataType::Date32 => {
                let days = array.as_primitive::<Date32Type>();
                (min(days).map(i64::from), max(days).map(i64::from))
            }
            DataType::Timestamp(..) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>();
                let day = |micros: i64| micros.div_euclid(DAY_MICROS);
                (min(micros).map(day), max(micros).map(day))
            }
            _ => return Ok(array),
        };
        if [lowest, highest]
            .into_iter()
            .flatten()
            .all(|day| DAYS.contains(&day))
        {
            return Ok(array);
        }
        Err(format!(
            "column '{}' has a date outside the years 1900 to 2299, which are all that ClickHouse \
             holds",
            column.name
        )
        .into())
    }

    fn clickhouse_type(data_type: &DataType) -> Option<(String, DataType)> {
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let (declared, arrow) = match data_type {
            DataType::Boolean => ("Bool", DataType::Boolean),
            DataType::Int8 => ("Int8", DataType::Int8),
            DataType::Int16 => ("Int16", DataType::Int16),
            DataType::Int32 => ("Int32", DataType::Int32),
            DataType::Int64 => ("Int64", DataType::Int64),
            DataType::UInt8 => ("UInt8", DataType::UInt8),
            DataType::UInt16 => ("UInt16", DataType::UInt16),
            DataType::UInt32 => ("UInt32", DataType::UInt32),
            DataType::UInt64 => ("UInt64", DataType::UInt64),
            DataType::Float16 | DataType::Float32 => ("Float32", DataType::Float32),
            DataType::Float64 => ("Float64", DataType::Float64),
            // Only new versions have a type for a time of day.
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Null
            | DataType::Time32(_)
            | DataType::Time64(_) => ("String", DataType::Utf8),
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => ("String", DataType::Binary),
            DataType::Date32 | DataType::Date64 => ("Date32", DataType::Date32),
            // One without a time zone is shown as written only in UTC.
            DataType::Timestamp(_, None) => {
                (TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, None))
            }
            DataType::Timestamp(_, Some(_)) => (TIMESTAMP, utc),
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s)
                if *s >= 0 =>
            {
                let arrow = match *p <= 38 {
                    true => DataType::Decimal128(*p, *s),
                    false => DataType::Decimal256(*p, *s),
                };
                return Some((format!("Decimal({p}, {s})"), arrow));
            }
            DataType::Dictionary(_, value) => return clickhouse_type(value),
            _ => return None,
        };
        Some((declared.to_string(), arrow))
    }
}
