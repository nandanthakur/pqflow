//! Publishing to Oracle Database.

use super::{server_target, WritableType};
use crate::connectors::databases::oracle;

pub(super) const TYPE: WritableType = WritableType {
    kind: &oracle::TYPE,
    max_name: 128,
    target: |at, table| {
        let schema = |connection: &super::Connection| connection.user.clone();
        server_target(&oracle::TYPE, at, table, schema, str::to_ascii_uppercase)
    },
    alone: false,
    #[cfg(feature = "oracle")]
    write: Some(|to, rows| {
        Box::pin(crate::connectors::databases::shared::replace::write_rows::<
            write::Oracle,
        >(to, rows))
    }),
    #[cfg(not(feature = "oracle"))]
    write: None,
};

/// `CREATE TABLE` and `ALTER TABLE` commit by themselves in Oracle, and any other statement
/// starts a transaction. Names without capitals are stored as Oracle stores one that isn't
/// quoted, so that queries need no quotes, and a source reads them back in small letters.
#[cfg(feature = "oracle")]
mod write {
    use crate::connectors::databases::destination::DatabaseTable;
    use crate::connectors::databases::oracle::{self as server, first_line, quoted};
    use crate::connectors::databases::shared::replace::{
        next_batch, texts, Column, Result, Writer,
    };
    use crate::connectors::databases::shared::select::blocking;
    use crate::util::sql::{quote_ident, quote_literal};
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::execution::SendableRecordBatchStream;
    use oracle::sql_type::ToSql;
    use oracle::Connection;
    use std::path::Path;
    use std::sync::Arc;

    /// The rows sent at once.
    const ROWS: usize = 1000;

    /// How the texts of values are read, whatever the server's own formats are.
    const FORMATS: &str = "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,' \
         NLS_DATE_FORMAT = 'YYYY-MM-DD' \
         NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF6' \
         NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF6TZH:TZM'";

    pub(crate) struct Oracle {
        connection: Arc<Connection>,
        /// The table with its schema, if it was given one, quoted.
        target: String,
        /// The SQL of the schema's name.
        owner: String,
        table: String,
    }

    impl Oracle {
        async fn with<T: Send + 'static>(
            &self,
            work: impl FnOnce(&Connection) -> oracle::Result<T> + Send + 'static,
        ) -> Result<T> {
            let connection = Arc::clone(&self.connection);
            blocking(move || work(&connection).map_err(|e| first_line(&e).into())).await
        }

        async fn query(&self, sql: String) -> Result<Vec<Vec<Option<String>>>> {
            self.with(move |db| {
                let rows = db.query(&sql, &[])?;
                rows.map(|row| {
                    let row = row?;
                    (0..row.sql_values().len()).map(|i| row.get(i)).collect()
                })
                .collect()
            })
            .await
        }

        /// The condition for a row of an `all_...` view to be about the table.
        fn is_table(&self) -> String {
            format!("owner = {} AND table_name = '{}'", self.owner, self.table)
        }
    }

    impl Writer for Oracle {
        const DDL_COMMITS: bool = true;

        async fn connect(to: &DatabaseTable, _: &Path) -> Result<Self> {
            let login = to.server().clone();
            let connection = blocking(move || server::connect(&login)).await?;
            let name = to.table.to_ascii_uppercase();
            let (owner, table) = match name.split_once('.') {
                Some((owner, table)) => (format!("'{owner}'"), table),
                None => (
                    "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')".to_string(),
                    name.as_str(),
                ),
            };
            let mut writer = Self {
                connection: Arc::new(connection),
                target: quoted(&to.table),
                owner,
                table: table.to_string(),
            };
            writer.run(FORMATS).await?;
            Ok(writer)
        }

        fn clean(to: &DatabaseTable, _: &Path, error: &str) -> String {
            to.server().clean(error)
        }

        fn stored_name(name: &str) -> String {
            match name.contains(|c: char| c.is_ascii_uppercase()) {
                true => name.to_string(),
                false => name.to_ascii_uppercase(),
            }
        }

        fn column_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
            oracle_type(data_type, key)
        }

        async fn run(&mut self, sql: &str) -> Result<()> {
            let sql = sql.to_string();
            self.with(move |db| db.execute(&sql, &[]).map(drop)).await
        }

        /// The lock keeps other writers out, but not readers.
        async fn begin(&mut self) -> Result<()> {
            let sql = format!("LOCK TABLE {} IN EXCLUSIVE MODE", self.target);
            self.run(&sql).await
        }

        async fn commit(&mut self) -> Result<()> {
            self.with(Connection::commit).await
        }

        async fn rollback(&mut self) -> Result<()> {
            self.with(Connection::rollback).await
        }

        async fn comment(&mut self) -> Result<Option<Option<String>>> {
            let sql = format!(
                "SELECT comments FROM all_tab_comments WHERE {}",
                self.is_table()
            );
            Ok(self.query(sql).await?.pop().and_then(|mut row| row.pop()))
        }

        /// `begin` takes it: a lock ends with the transaction, and altering the table ends one.
        async fn lock(&mut self) -> Result<()> {
            Ok(())
        }

        async fn columns(&mut self) -> Result<Vec<(String, String)>> {
            let sql = format!(
                "SELECT column_name, CASE \
                 WHEN data_type = 'NUMBER' THEN 'NUMBER(' || data_precision || ',' || data_scale || ')' \
                 WHEN data_type = 'VARCHAR2' THEN 'VARCHAR2(' || data_length || ' BYTE)' \
                 WHEN data_type = 'RAW' THEN 'RAW(' || data_length || ')' \
                 ELSE data_type END \
                 FROM all_tab_columns WHERE {} ORDER BY column_id",
                self.is_table()
            );
            let rows = self.query(sql).await?.into_iter();
            Ok(rows
                .filter_map(|mut row| {
                    let declared = row.pop()??;
                    Some((row.pop()??, declared))
                })
                .collect())
        }

        async fn key(&mut self) -> Result<Vec<String>> {
            let sql = format!(
                "SELECT column_name FROM all_cons_columns \
                 WHERE (owner, constraint_name) IN (SELECT owner, constraint_name \
                 FROM all_constraints WHERE constraint_type = 'P' AND {})",
                self.is_table()
            );
            Ok(self
                .query(sql)
                .await?
                .concat()
                .into_iter()
                .flatten()
                .collect())
        }

        async fn create(&mut self, columns: &[Column], keys: &[String], mark: &str) -> Result<()> {
            let mut parts: Vec<String> = columns.iter().map(define).collect();
            if !keys.is_empty() {
                parts.push(format!("PRIMARY KEY ({})", list(keys.iter())));
            }
            let (target, parts) = (self.target.clone(), parts.join(", "));
            self.run(&format!("CREATE TABLE {target} ({parts})"))
                .await?;
            let mark = quote_literal(mark);
            self.run(&format!("COMMENT ON TABLE {target} IS {mark}"))
                .await
        }

        async fn add(&mut self, column: &Column) -> Result<()> {
            let sql = format!("ALTER TABLE {} ADD ({})", self.target, define(column));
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
            let sql = insert(&self.target, columns, keys);
            let mut written = 0;
            while let Some(batch) = next_batch(&mut rows).await? {
                let (sql, count) = (sql.clone(), batch.num_rows());
                let texts = texts(columns, &batch)?;
                self.with(move |db| {
                    let mut batch = db.batch(&sql, ROWS).build()?;
                    for row in 0..count {
                        let cells: Vec<&dyn ToSql> =
                            texts.iter().map(|c| &c[row] as &dyn ToSql).collect();
                        batch.append_row(&cells)?;
                    }
                    batch.execute()
                })
                .await?;
                written += count as u64;
            }
            Ok(written)
        }
    }

    fn insert(target: &str, columns: &[Column], keys: &[String]) -> String {
        let values = || {
            columns.iter().enumerate().map(|(i, column)| {
                let i = i + 1;
                match &column.arrow {
                    // Arrow prints bytes as bare hex.
                    DataType::Binary => format!("HEXTORAW(:{i})"),
                    // Oracle's formats have no `Z` for UTC.
                    DataType::Timestamp(_, Some(_)) => {
                        format!("CAST(REPLACE(:{i}, 'Z', '+00:00') AS {})", column.declared)
                    }
                    // `CAST` takes the session's formats.
                    _ => format!("CAST(:{i} AS {})", column.declared),
                }
            })
        };
        let names = list(columns.iter().map(|c| &c.name));
        if keys.is_empty() {
            let values: Vec<String> = values().collect();
            return format!(
                "INSERT INTO {target} ({names}) VALUES ({})",
                values.join(", ")
            );
        }
        let row: Vec<String> = values()
            .zip(columns)
            .map(|(value, column)| format!("{value} AS {}", quote_ident(&column.name)))
            .collect();
        let each = |columns: Vec<&String>, text: fn(&str) -> String, with: &str| {
            let texts: Vec<String> = columns.iter().map(|n| text(&quote_ident(n))).collect();
            texts.join(with)
        };
        let others: Vec<&String> = columns
            .iter()
            .map(|c| &c.name)
            .filter(|name| !keys.contains(name))
            .collect();
        let update = match others.is_empty() {
            true => String::new(),
            false => format!(
                " WHEN MATCHED THEN UPDATE SET {}",
                each(others, |n| format!("t.{n} = s.{n}"), ", ")
            ),
        };
        format!(
            "MERGE INTO {target} t USING (SELECT {} FROM dual) s ON ({}){update} \
             WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({})",
            row.join(", "),
            each(keys.iter().collect(), |n| format!("t.{n} = s.{n}"), " AND "),
            each(
                columns.iter().map(|c| &c.name).collect(),
                |n| format!("s.{n}"),
                ", "
            )
        )
    }

    fn define(column: &Column) -> String {
        format!("{} {}", quote_ident(&column.name), column.declared)
    }

    /// The Oracle type of a column, and the Arrow type whose text it reads. `None` for a time
    /// of day, which Oracle has no type for.
    fn oracle_type(data_type: &DataType, key: bool) -> Option<(String, DataType)> {
        let micros =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
        let (declared, arrow) = match data_type {
            DataType::Boolean => ("NUMBER(1,0)", DataType::Int8),
            DataType::Int8 | DataType::UInt8 | DataType::Int16 => ("NUMBER(5,0)", DataType::Int16),
            DataType::UInt16 | DataType::Int32 => ("NUMBER(10,0)", DataType::Int32),
            DataType::UInt32 | DataType::Int64 => ("NUMBER(19,0)", DataType::Int64),
            DataType::UInt64 => ("NUMBER(20,0)", DataType::UInt64),
            DataType::Float16 | DataType::Float32 => ("BINARY_FLOAT", DataType::Float32),
            DataType::Float64 => ("BINARY_DOUBLE", DataType::Float64),
            // The longest that an index takes with blocks of 8 KB, and that any column takes.
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => (
                match key {
                    true => "VARCHAR2(1000 BYTE)",
                    false => "VARCHAR2(4000 BYTE)",
                },
                DataType::Utf8,
            ),
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => ("RAW(2000)", DataType::Binary),
            DataType::Date32 | DataType::Date64 => ("DATE", DataType::Date32),
            DataType::Timestamp(_, None) => ("TIMESTAMP(6)", micros(None)),
            DataType::Timestamp(_, Some(_)) => ("TIMESTAMP(6) WITH TIME ZONE", micros(Some("UTC"))),
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s)
                if *p <= 38 && *s >= 0 =>
            {
                return Some((format!("NUMBER({p},{s})"), data_type.clone()))
            }
            DataType::Dictionary(_, value) => return oracle_type(value, key),
            _ => return None,
        };
        Some((declared.to_string(), arrow))
    }

    fn list<'a>(names: impl Iterator<Item = &'a String>) -> String {
        names.map(|n| quote_ident(n)).collect::<Vec<_>>().join(", ")
    }
}
