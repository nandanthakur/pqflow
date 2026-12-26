//! Publishing to Postgres.

use super::WritableType;
use crate::connectors::database::{postgres, DatabaseAt};

pub(super) const TYPE: WritableType = WritableType {
    kind: &postgres::TYPE,
    // Postgres silently cuts a longer one.
    max_name: 63,
    target: |at, table| match at {
        DatabaseAt::Server(connection) => postgres::target(connection, table),
        _ => unreachable!("Postgres is a server"),
    },
    #[cfg(feature = "postgres")]
    write: Some(|to, rows| Box::pin(super::table::write_rows::<write::Postgres>(to, rows))),
    #[cfg(not(feature = "postgres"))]
    write: None,
};

/// Everything, the check that the table is pqflow's included, happens in one transaction.
///
/// Postgres casts every value from text: a column travels as one `text[]` parameter.
#[cfg(feature = "postgres")]
mod write {
    use crate::connectors::database::{postgres, Connection, DatabaseAt};
    use crate::connectors::database_destination::table::{
        next_batch, texts, Column, Result, Writer,
    };
    use crate::connectors::database_destination::DatabaseTable;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion_table_providers::sql::db_connection_pool::dbconnection::postgresconn::PostgresConnection;
    use std::path::Path;

    pub(crate) struct Postgres {
        connection: PostgresConnection,
        schema: String,
        table: String,
        /// Both, quoted.
        target: String,
    }

    fn server(to: &DatabaseTable) -> &Connection {
        match &to.at {
            DatabaseAt::Server(connection) => connection,
            _ => unreachable!("Postgres is a server"),
        }
    }

    impl Writer for Postgres {
        async fn connect(to: &DatabaseTable, _: &Path) -> Result<Self> {
            let (schema, table) = postgres::schema_and_table(&to.table);
            let pool = postgres::connect(server(to)).await?;
            Ok(Self {
                connection: pool.connect_direct().await?,
                schema: schema.to_string(),
                table: table.to_string(),
                target: format!("{}.{}", quote(schema), quote(table)),
            })
        }

        fn clean(to: &DatabaseTable, error: &str) -> String {
            server(to).explain(error)
        }

        fn column_type(data_type: &DataType) -> Option<(String, DataType)> {
            postgres_type(data_type)
        }

        async fn run(&mut self, sql: &str) -> Result<()> {
            Ok(self.connection.conn.batch_execute(sql).await?)
        }

        async fn comment(&mut self) -> Result<Option<Option<String>>> {
            let sql = format!(
                "SELECT obj_description(c.oid, 'pg_class') FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{}' AND c.relname = '{}'",
                self.schema, self.table
            );
            let rows = self.connection.conn.query(&sql, &[]).await?;
            Ok(rows.first().map(|row| row.try_get(0)).transpose()?)
        }

        async fn lock(&mut self) -> Result<()> {
            let sql = format!("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE", self.target);
            self.run(&sql).await
        }

        async fn columns(&mut self) -> Result<Vec<(String, String)>> {
            let sql = postgres::columns_sql(&self.schema, &self.table);
            let rows = self.connection.conn.query(&sql, &[]).await?;
            rows.iter()
                .map(|row| Ok((row.try_get(0)?, row.try_get(1)?)))
                .collect()
        }

        async fn key(&mut self) -> Result<Vec<String>> {
            let sql = format!(
                "SELECT a.attname::text FROM pg_catalog.pg_index i \
             JOIN pg_catalog.pg_attribute a \
             ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
             WHERE i.indisprimary AND i.indrelid = '{}'::regclass",
                self.target
            );
            let rows = self.connection.conn.query(&sql, &[]).await?;
            rows.iter().map(|row| Ok(row.try_get(0)?)).collect()
        }

        async fn create(
            &mut self,
            columns: &[Column],
            keys: &[String],
            comment: &str,
        ) -> Result<()> {
            let sql = create(&self.target, columns, keys, comment);
            self.run(&sql).await
        }

        async fn add(&mut self, column: &Column) -> Result<()> {
            let sql = format!(
                "ALTER TABLE {} ADD COLUMN {} {}",
                self.target,
                quote(&column.name),
                column.declared
            );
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
            let client = &self.connection.conn;
            let insert = client.prepare(&insert(&self.target, columns, keys)).await?;
            let mut written = 0;
            while let Some(batch) = next_batch(&mut rows).await? {
                written += client.execute_raw(&insert, texts(columns, &batch)?).await?;
            }
            Ok(written)
        }
    }

    /// The value of the text column `from`.
    fn value(column: &Column, from: &str) -> String {
        match column.arrow {
            // Arrow prints bytes as bare hex.
            DataType::Binary => format!("decode({from}, 'hex')"),
            _ => format!("{from}::{}", column.declared),
        }
    }

    fn create(target: &str, columns: &[Column], keys: &[String], mark: &str) -> String {
        let mut parts: Vec<String> = columns
            .iter()
            .map(|c| format!("{} {}", quote(&c.name), c.declared))
            .collect();
        if !keys.is_empty() {
            parts.push(format!("PRIMARY KEY ({})", quoted(keys.iter())));
        }
        format!(
            "SET LOCAL standard_conforming_strings = on; CREATE TABLE {target} ({}); \
         COMMENT ON TABLE {target} IS '{}'",
            parts.join(", "),
            mark.replace('\'', "''")
        )
    }

    /// Takes one text array per column, so values are only ever parameters.
    fn insert(target: &str, columns: &[Column], keys: &[String]) -> String {
        let from = |i: usize| format!("c{i}");
        let numbered = || columns.iter().enumerate();
        let list = |items: Vec<String>| items.join(", ");
        let mut sql = format!(
            "INSERT INTO {target} ({}) SELECT {} FROM unnest({}) AS r({})",
            quoted(columns.iter().map(|c| &c.name)),
            list(numbered().map(|(i, c)| value(c, &from(i))).collect()),
            list(
                numbered()
                    .map(|(i, _)| format!("${}::text[]", i + 1))
                    .collect()
            ),
            list(numbered().map(|(i, _)| from(i)).collect()),
        );
        if !keys.is_empty() {
            let set: Vec<String> = columns
                .iter()
                .filter(|c| !keys.contains(&c.name))
                .map(|c| format!("{0} = EXCLUDED.{0}", quote(&c.name)))
                .collect();
            let action = match set.is_empty() {
                true => "NOTHING".to_string(),
                false => format!("UPDATE SET {}", set.join(", ")),
            };
            sql.push_str(&format!(
                " ON CONFLICT ({}) DO {action}",
                quoted(keys.iter())
            ));
        }
        sql
    }

    fn quote(name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    fn quoted<'a>(names: impl Iterator<Item = &'a String>) -> String {
        names.map(|n| quote(n)).collect::<Vec<_>>().join(", ")
    }

    /// The Postgres type of a column, and the Arrow type whose text it reads.
    fn postgres_type(data_type: &DataType) -> Option<(String, DataType)> {
        // Postgres keeps microseconds.
        let micros =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
        let (declared, arrow) = match data_type {
            DataType::Boolean => ("boolean", DataType::Boolean),
            DataType::Int8 | DataType::UInt8 | DataType::Int16 => ("smallint", DataType::Int16),
            DataType::UInt16 | DataType::Int32 => ("integer", DataType::Int32),
            DataType::UInt32 | DataType::Int64 => ("bigint", DataType::Int64),
            DataType::UInt64 => ("numeric(20,0)", DataType::UInt64),
            DataType::Float16 | DataType::Float32 => ("real", DataType::Float32),
            DataType::Float64 => ("double precision", DataType::Float64),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                ("text", DataType::Utf8)
            }
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => ("bytea", DataType::Binary),
            DataType::Date32 | DataType::Date64 => ("date", DataType::Date32),
            DataType::Timestamp(_, None) => ("timestamp without time zone", micros(None)),
            DataType::Timestamp(_, Some(_)) => ("timestamp with time zone", micros(Some("UTC"))),
            DataType::Time32(_) | DataType::Time64(_) => (
                "time without time zone",
                DataType::Time64(TimeUnit::Microsecond),
            ),
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s)
                if *s >= 0 =>
            {
                return Some((format!("numeric({p},{s})"), data_type.clone()))
            }
            DataType::Dictionary(_, value) => return postgres_type(value),
            _ => return None,
        };
        Some((declared.to_string(), arrow))
    }
}
