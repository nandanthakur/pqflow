//! Publishing to a SQLite file, which is created if it isn't there.
//!
//! SQLite has no comments on tables, but it keeps the text of `CREATE TABLE`, with the comments
//! in it, also when a column is added.
//!
//! A column has a type SQLite reads the value back as: whole numbers and floats are bound as
//! such, and what SQLite has no type for is text.

use crate::connectors::databases::destination::DatabaseTable;
use crate::connectors::databases::shared::replace::{
    next_batch, strict_cast, texts_of, Column, Result, Writer,
};
use crate::util::sql::quote_ident;
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Float64Type, Int64Type, TimeUnit};
use datafusion::execution::SendableRecordBatchStream;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::sqliteconn::SqliteConnection;
use datafusion_table_providers::sql::db_connection_pool::sqlitepool::SqliteConnectionPool;
use datafusion_table_providers::sql::db_connection_pool::{DbConnectionPool, JoinPushDown, Mode};
use std::path::Path;
use std::time::Duration;

/// How long to wait for another program that has the file locked.
const BUSY: Duration = Duration::from_secs(60);
/// The digits that a `REAL`, which SQLite makes of a decimal, keeps.
const EXACT_DIGITS: u8 = 15;

pub(crate) struct Sqlite {
    connection: SqliteConnection,
    table: String,
    /// The table, quoted.
    target: String,
}

impl Sqlite {
    async fn query(&self, sql: String) -> Result<Vec<Vec<Option<String>>>> {
        self.connection
            .conn
            .call_raw(move |db| {
                let mut statement = db.prepare(&sql)?;
                let width = statement.column_count();
                let mut rows = statement.query([])?;
                let mut read = Vec::new();
                while let Some(row) = rows.next()? {
                    let cells = (0..width).map(|i| row.get::<_, Option<String>>(i));
                    read.push(cells.collect::<std::result::Result<_, _>>()?);
                }
                Ok(read)
            })
            .await?
    }

    /// Run `sql` for every row, with its values as the parameters. Returns how many rows there
    /// were.
    async fn send(
        &self,
        sql: String,
        columns: &[Column],
        mut rows: SendableRecordBatchStream,
    ) -> Result<u64> {
        let mut sent = 0;
        while let Some(batch) = next_batch(&mut rows).await? {
            let (sql, cells) = (sql.clone(), cells(columns, &batch)?);
            let count = batch.num_rows();
            let ran = self.connection.conn.call_raw(move |db| -> Result<()> {
                let mut statement = db.prepare_cached(&sql)?;
                for row in 0..count {
                    for (i, cells) in cells.iter().enumerate() {
                        let i = i + 1;
                        match cells {
                            Cells::Int(values) => statement.raw_bind_parameter(i, values[row])?,
                            Cells::Float(values) => statement.raw_bind_parameter(i, values[row])?,
                            Cells::Bytes(values) => {
                                statement.raw_bind_parameter(i, values[row].as_deref())?
                            }
                            Cells::Text(values) => {
                                statement.raw_bind_parameter(i, values[row].as_deref())?
                            }
                        }
                    }
                    statement.raw_execute()?;
                }
                Ok(())
            });
            ran.await??;
            sent += count as u64;
        }
        Ok(sent)
    }
}

impl Writer for Sqlite {
    type Of = super::Sqlite;

    async fn connect(to: &DatabaseTable<Self::Of>, project: &Path) -> Result<Self> {
        let path = to.at.path(project).display().to_string();
        // `connect` clones the connection the pool opens, so there is one.
        let pool =
            SqliteConnectionPool::new(&path, Mode::File, JoinPushDown::Disallow, vec![], BUSY)
                .await?;
        let mut connection = pool.connect().await?;
        let connection = connection
            .as_any_mut()
            .downcast_mut::<SqliteConnection>()
            .ok_or("the connection is not SQLite's")?;
        let connection = SqliteConnection {
            conn: connection.conn.clone(),
            schemas: connection.schemas.clone(),
        };
        connection
            .conn
            .call_raw(|db| db.busy_timeout(BUSY))
            .await??;
        let mut writer = Self {
            connection,
            table: String::new(),
            target: String::new(),
        };
        // Else what is deleted or replaced stays readable in the bytes of the file.
        writer.run("PRAGMA secure_delete = ON").await?;
        writer.turn_to(&to.table);
        Ok(writer)
    }

    fn turn_to(&mut self, table: &str) {
        let (schema, table) = table.split_once('.').unwrap_or(("main", table));
        self.table = table.to_string();
        self.target = format!("{}.{}", quote_ident(schema), quote_ident(table));
    }

    fn clean(to: &DatabaseTable<Self::Of>, project: &Path, error: &str) -> String {
        to.at.clean(project, error)
    }

    fn column_type(data_type: &DataType, _: bool) -> Option<(String, DataType)> {
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let (declared, arrow) = match data_type {
            DataType::Boolean => ("BOOLEAN", DataType::Int64),
            t if t.is_integer() => ("INTEGER", DataType::Int64),
            t if t.is_floating() => ("REAL", DataType::Float64),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                ("TEXT", DataType::Utf8)
            }
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => ("BLOB", DataType::Binary),
            DataType::Date32 | DataType::Date64 => ("DATE", DataType::Date32),
            DataType::Timestamp(_, None) => {
                ("DATETIME", DataType::Timestamp(TimeUnit::Microsecond, None))
            }
            DataType::Timestamp(_, Some(_)) => ("DATETIME", utc),
            DataType::Time32(_) | DataType::Time64(_) => {
                ("TIME", DataType::Time64(TimeUnit::Microsecond))
            }
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s) => {
                let declared = match *p <= EXACT_DIGITS && *s >= 0 {
                    true => format!("DECIMAL({p},{s})"),
                    false => "TEXT".to_string(),
                };
                return Some((declared, data_type.clone()));
            }
            DataType::Dictionary(_, value) => return Self::column_type(value, false),
            _ => return None,
        };
        Some((declared.to_string(), arrow))
    }

    async fn run(&mut self, sql: &str) -> Result<()> {
        let sql = sql.to_string();
        let ran = self
            .connection
            .conn
            .call_raw(move |db| db.execute_batch(&sql));
        Ok(ran.await??)
    }

    /// Takes the lock for writing at once, which `lock` would come too late for.
    async fn begin(&mut self) -> Result<()> {
        self.run("BEGIN IMMEDIATE").await
    }

    async fn comment(&mut self) -> Result<Option<Option<String>>> {
        let sql = format!(
            "SELECT sql FROM sqlite_master WHERE type IN ('table', 'view') \
             AND lower(name) = lower('{}')",
            self.table
        );
        let found = self.query(sql).await?.into_iter().next();
        Ok(found.map(|mut row| {
            let created = row.pop()??;
            let (_, rest) = created.split_once("(/* ")?;
            rest.split_once(" */").map(|(mark, _)| mark.to_string())
        }))
    }

    async fn lock(&mut self) -> Result<()> {
        Ok(())
    }

    async fn columns(&mut self) -> Result<Vec<(String, String)>> {
        let sql = format!("SELECT name, type FROM pragma_table_info('{}')", self.table);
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
            "SELECT name FROM pragma_table_info('{}') WHERE pk > 0",
            self.table
        );
        Ok(self
            .query(sql)
            .await?
            .into_iter()
            .flatten()
            .flatten()
            .collect())
    }

    async fn create(&mut self, columns: &[Column], keys: &[String], mark: &str) -> Result<()> {
        let mut parts: Vec<String> = columns
            .iter()
            .map(|c| {
                // SQLite allows NULL in a primary key.
                let null = if keys.contains(&c.name) {
                    " NOT NULL"
                } else {
                    ""
                };
                format!("{} {}{null}", quote_ident(&c.name), c.declared)
            })
            .collect();
        if !keys.is_empty() {
            parts.push(format!("PRIMARY KEY ({})", quoted(keys.iter())));
        }
        let (target, parts) = (&self.target, parts.join(", "));
        self.run(&format!("CREATE TABLE {target} (/* {mark} */ {parts})"))
            .await
    }

    async fn add(&mut self, column: &Column) -> Result<()> {
        let (target, name) = (&self.target, quote_ident(&column.name));
        let sql = format!("ALTER TABLE {target} ADD COLUMN {name} {}", column.declared);
        self.run(&sql).await
    }

    fn quoted(&self) -> &str {
        &self.target
    }

    async fn clear(&mut self) -> Result<()> {
        let sql = format!("DELETE FROM {}", self.target);
        self.run(&sql).await
    }

    async fn insert(
        &mut self,
        columns: &[Column],
        keys: &[String],
        rows: SendableRecordBatchStream,
    ) -> Result<u64> {
        let sql = insert(&self.target, columns, keys);
        self.send(sql, columns, rows).await
    }

    async fn delete(&mut self, keys: &[Column], rows: SendableRecordBatchStream) -> Result<u64> {
        let sql = delete(&self.target, keys);
        self.send(sql, keys, rows).await
    }

    /// `secure_delete` doesn't reach what was deleted without it, by an older pqflow or another
    /// program, so the file is written anew. In WAL mode the old pages are in a second file until
    /// a checkpoint, which has to wait for readers.
    async fn wipe_deleted(&mut self) -> Result<()> {
        self.run("VACUUM").await?;
        let checkpoint = self
            .connection
            .conn
            .call_raw(|db| db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0)));
        match checkpoint.await?? {
            0i64 => Ok(()),
            _ => Err(
                "another program is reading the file, so its -wal file still has what was erased"
                    .into(),
            ),
        }
    }
}
/// The values of one column.
enum Cells {
    Int(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
    Bytes(Vec<Option<Vec<u8>>>),
    Text(Vec<Option<String>>),
}

fn cells(columns: &[Column], batch: &RecordBatch) -> Result<Vec<Cells>> {
    let cells = columns.iter().zip(batch.columns()).map(|(column, array)| {
        let array = strict_cast(array, &column.arrow)?;
        Ok(match column.arrow {
            DataType::Int64 => Cells::Int(array.as_primitive::<Int64Type>().iter().collect()),
            DataType::Float64 => {
                let values = array.as_primitive::<Float64Type>();
                if values.iter().flatten().any(f64::is_nan) {
                    let name = &column.name;
                    return Err(format!(
                        "column '{name}' has a NaN, which SQLite can't hold; make it NULL in \
                         the model's SQL"
                    )
                    .into());
                }
                Cells::Float(values.iter().collect())
            }
            DataType::Binary => {
                let values = array.as_binary::<i32>().iter();
                Cells::Bytes(values.map(|v| v.map(<[u8]>::to_vec)).collect())
            }
            _ => Cells::Text(texts_of(&array)?),
        })
    });
    cells.collect()
}

fn delete(target: &str, keys: &[Column]) -> String {
    let same: Vec<String> = keys
        .iter()
        .map(|key| format!("{} = ?", quote_ident(&key.name)))
        .collect();
    format!("DELETE FROM {target} WHERE {}", same.join(" AND "))
}

fn insert(target: &str, columns: &[Column], keys: &[String]) -> String {
    let mut sql = format!(
        "INSERT INTO {target} ({}) VALUES ({})",
        quoted(columns.iter().map(|c| &c.name)),
        vec!["?"; columns.len()].join(", ")
    );
    if !keys.is_empty() {
        let set: Vec<String> = columns
            .iter()
            .filter(|c| !keys.contains(&c.name))
            .map(|c| format!("{0} = excluded.{0}", quote_ident(&c.name)))
            .collect();
        let action = match set.is_empty() {
            true => "NOTHING".to_string(),
            false => format!("UPDATE SET {}", set.join(", ")),
        };
        let keys = quoted(keys.iter());
        sql.push_str(&format!(" ON CONFLICT ({keys}) DO {action}"));
    }
    sql
}

fn quoted<'a>(names: impl Iterator<Item = &'a String>) -> String {
    names.map(|n| quote_ident(n)).collect::<Vec<_>>().join(", ")
}
