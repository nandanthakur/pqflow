//! Publishing to a DuckDB file, which is created if it isn't there.
//!
//! Other processes can't open the file during a publish.
//!
//! DuckDB doesn't overwrite what is deleted, and has no `VACUUM` that writes a file anew. So after
//! a publish that erased somebody, `wipe_deleted` copies what is left to a new file beside it and
//! renames that to the old one's name. A run that is stopped before that leaves the old file, and
//! the next run publishes and copies again.

use crate::connectors::databases::destination::DatabaseTable;
use crate::connectors::databases::duckdb::{locked, spill_directory};
use crate::connectors::databases::shared::replace::{
    groups, insert_values, next_batch, texts, Column, Result, Writer,
};
use crate::connectors::databases::shared::select::blocking;
use crate::util::sql::{quote_ident, quote_literal};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::execution::SendableRecordBatchStream;
use duckdb::{AccessMode, Config, Connection};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const MOST_VALUES: usize = 10_000;

pub(crate) struct DuckDb {
    connection: Arc<Mutex<Connection>>,
    /// Not a link to it, which would be replaced instead of the file.
    file: PathBuf,
    catalog: String,
    schema: String,
    table: String,
    /// The table, quoted, in the file's own catalog.
    target: String,
}

impl DuckDb {
    async fn with<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = Arc::clone(&self.connection);
        blocking(move || {
            let connection = connection.lock().map_err(|_| "a publish panicked")?;
            work(&connection)
        })
        .await
    }

    async fn query(&self, sql: String) -> Result<Vec<Vec<Option<String>>>> {
        self.with(move |db| {
            let mut statement = db.prepare(&sql)?;
            let mut rows = statement.query([])?;
            let mut read = Vec::new();
            while let Some(row) = rows.next()? {
                let cells = (0..row.as_ref().column_count()).map(|i| row.get(i));
                read.push(cells.collect::<duckdb::Result<_>>()?);
            }
            Ok(read)
        })
        .await
    }

    /// The condition for a row of a `duckdb_...()` function to be about the table.
    fn is_table(&self) -> String {
        format!(
            "database_name = current_database() AND lower(schema_name) = lower('{}') \
             AND lower(table_name) = lower('{}')",
            self.schema, self.table
        )
    }

    /// Run a statement for every group of rows; `sql` is given how many the group has. Returns how
    /// many rows there were.
    async fn send(
        &self,
        columns: &[Column],
        mut rows: SendableRecordBatchStream,
        sql: impl Fn(usize) -> String + Send,
    ) -> Result<u64> {
        let mut sent = 0;
        while let Some(batch) = next_batch(&mut rows).await? {
            sent += batch.num_rows() as u64;
            for group in groups(texts(columns, &batch)?, MOST_VALUES) {
                let sql = sql(group.len() / columns.len());
                self.with(move |db| {
                    let mut statement = db.prepare_cached(&sql)?;
                    for (i, value) in group.iter().enumerate() {
                        statement.raw_bind_parameter(i + 1, value.as_deref())?;
                    }
                    statement.raw_execute()?;
                    Ok(())
                })
                .await?;
            }
        }
        Ok(sent)
    }
}

impl Writer for DuckDb {
    type Of = super::Duckdb;

    async fn connect(to: &DatabaseTable<Self::Of>, project: &Path) -> Result<Self> {
        let path = to.at.path(project);
        let (connection, file) = blocking(move || {
            let config = Config::default()
                .access_mode(AccessMode::ReadWrite)?
                .with("temp_directory", spill_directory())?
                .with("autoinstall_known_extensions", "false")?;
            let connection = Connection::open_with_flags(&path, config)?;
            Ok((connection, std::fs::canonicalize(path)?))
        })
        .await?;
        let catalog = connection.query_row("SELECT current_database()", [], |row| {
            row.get::<_, String>(0)
        })?;
        let mut writer = Self {
            connection: Arc::new(Mutex::new(connection)),
            file,
            catalog,
            schema: String::new(),
            table: String::new(),
            target: String::new(),
        };
        writer.turn_to(&to.table);
        Ok(writer)
    }

    fn turn_to(&mut self, table: &str) {
        let (schema, table) = table.split_once('.').unwrap_or(("main", table));
        self.target = [self.catalog.as_str(), schema, table]
            .map(quote_ident)
            .join(".");
        self.schema = schema.to_string();
        self.table = table.to_string();
    }

    fn clean(to: &DatabaseTable<Self::Of>, project: &Path, error: &str) -> String {
        match locked(error) {
            Some(locked) => locked.to_string(),
            None => to.at.clean(project, error),
        }
    }

    fn column_type(data_type: &DataType, _: bool) -> Option<(String, DataType)> {
        duckdb_type(data_type)
    }

    async fn run(&mut self, sql: &str) -> Result<()> {
        let sql = sql.to_string();
        self.with(move |db| Ok(db.execute_batch(&sql)?)).await
    }

    async fn comment(&mut self) -> Result<Option<Option<String>>> {
        let table = self.is_table();
        let sql = format!(
            "SELECT comment FROM duckdb_tables() WHERE {table} UNION ALL \
             SELECT NULL FROM duckdb_views() WHERE {}",
            table.replace("table_name", "view_name")
        );
        Ok(self.query(sql).await?.pop().and_then(|mut row| row.pop()))
    }

    async fn lock(&mut self) -> Result<()> {
        Ok(())
    }

    async fn columns(&mut self) -> Result<Vec<(String, String)>> {
        let sql = format!(
            "SELECT column_name, data_type FROM duckdb_columns() WHERE {} \
             ORDER BY column_index",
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
            "SELECT unnest(constraint_column_names) FROM duckdb_constraints() \
             WHERE constraint_type = 'PRIMARY KEY' AND {}",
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
            parts.push(format!("PRIMARY KEY ({})", quoted(keys.iter())));
        }
        let sql = format!(
            "CREATE TABLE {0} ({1}); COMMENT ON TABLE {0} IS {2}",
            self.target,
            parts.join(", "),
            quote_literal(mark)
        );
        self.run(&sql).await
    }

    async fn add(&mut self, column: &Column) -> Result<()> {
        let sql = format!("ALTER TABLE {} ADD COLUMN {}", self.target, define(column));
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
        let target = self.target.clone();
        self.send(columns, rows, |n| insert(&target, columns, keys, n))
            .await
    }

    async fn delete(&mut self, keys: &[Column], rows: SendableRecordBatchStream) -> Result<u64> {
        let target = self.target.clone();
        self.send(keys, rows, |n| delete(&target, keys, n)).await
    }

    async fn wipe_deleted(&mut self) -> Result<()> {
        let (file, catalog) = (self.file.clone(), self.catalog.clone());
        self.with(move |db| write_anew(db, &catalog, &file)).await
    }
}

/// Replaces the file by a copy that has only what can be read in its tables. The connection is
/// still to the old file afterwards, whose lock keeps others from writing to it until then.
fn write_anew(db: &Connection, catalog: &str, file: &Path) -> Result<()> {
    let beside = |end: &str| {
        let mut path = OsString::from(file);
        path.push(end);
        PathBuf::from(path)
    };
    let (new, new_wal) = (beside(".pqflow-new"), beside(".pqflow-new.wal"));
    let remove = || remove_if_there(&new).and_then(|()| remove_if_there(&new_wal));
    // Of a run that was stopped.
    remove()?;
    let copied = copy(db, catalog, &new).and_then(|()| {
        std::fs::set_permissions(&new, std::fs::metadata(file)?.permissions())?;
        Ok(std::fs::rename(&new, file)?)
    });
    copied.map_err(|e| {
        let left = match remove() {
            Ok(()) => String::new(),
            Err(e) => format!("; the copy beside it could not be removed either: {e}"),
        };
        format!("the file could not be written anew, so it still has what was erased: {e}{left}")
            .into()
    })
}

fn copy(db: &Connection, catalog: &str, new: &Path) -> Result<()> {
    // An older DuckDB that reads the file has to be able to read the new one.
    let (version, block_size) = db.query_row(
        "SELECT tags['storage_version'], block_size FROM duckdb_databases() \
         JOIN pragma_database_size() USING (database_name) \
         WHERE database_name = current_database()",
        [],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
    )?;
    let version = version.split(['+', ' ']).next().unwrap_or_default();
    let path = new.to_str().ok_or("its path is not UTF-8")?;
    let (from, to) = (quote_ident(catalog), quote_ident(&format!("{catalog}_new")));
    Ok(db.execute_batch(&format!(
        "CHECKPOINT {from}; \
         ATTACH {} AS {to} (STORAGE_VERSION {}, BLOCK_SIZE {block_size}); \
         COPY FROM DATABASE {from} TO {to}; CHECKPOINT {to}; DETACH {to}",
        quote_literal(path),
        quote_literal(version),
    ))?)
}

fn remove_if_there(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
fn values(columns: &[Column], rows: usize) -> String {
    insert_values(columns, rows, |column, _| match column.arrow {
        // Arrow prints bytes as bare hex.
        DataType::Binary => "unhex(?::VARCHAR)".to_string(),
        _ => format!("?::VARCHAR::{}", column.declared),
    })
}

fn delete(target: &str, keys: &[Column], rows: usize) -> String {
    format!(
        "DELETE FROM {target} WHERE ({}) IN ({})",
        quoted(keys.iter().map(|c| &c.name)),
        values(keys, rows)
    )
}

fn insert(target: &str, columns: &[Column], keys: &[String], rows: usize) -> String {
    let mut sql = format!(
        "INSERT INTO {target} ({}) VALUES {}",
        quoted(columns.iter().map(|c| &c.name)),
        values(columns, rows)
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

fn define(column: &Column) -> String {
    format!("{} {}", quote_ident(&column.name), column.declared)
}

/// The DuckDB type of a column, and the Arrow type whose text it reads.
fn duckdb_type(data_type: &DataType) -> Option<(String, DataType)> {
    let micros =
        |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
    let (declared, arrow) = match data_type {
        DataType::Boolean => ("BOOLEAN", DataType::Boolean),
        DataType::Int8 => ("TINYINT", DataType::Int8),
        DataType::Int16 => ("SMALLINT", DataType::Int16),
        DataType::Int32 => ("INTEGER", DataType::Int32),
        DataType::Int64 => ("BIGINT", DataType::Int64),
        DataType::UInt8 => ("UTINYINT", DataType::UInt8),
        DataType::UInt16 => ("USMALLINT", DataType::UInt16),
        DataType::UInt32 => ("UINTEGER", DataType::UInt32),
        DataType::UInt64 => ("UBIGINT", DataType::UInt64),
        DataType::Float16 | DataType::Float32 => ("FLOAT", DataType::Float32),
        DataType::Float64 => ("DOUBLE", DataType::Float64),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            ("VARCHAR", DataType::Utf8)
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => ("BLOB", DataType::Binary),
        DataType::Date32 | DataType::Date64 => ("DATE", DataType::Date32),
        DataType::Timestamp(_, None) => ("TIMESTAMP", micros(None)),
        DataType::Timestamp(_, Some(_)) => ("TIMESTAMP WITH TIME ZONE", micros(Some("UTC"))),
        DataType::Time32(_) | DataType::Time64(_) => {
            ("TIME", DataType::Time64(TimeUnit::Microsecond))
        }
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s)
            if *p <= 38 && *s >= 0 =>
        {
            return Some((format!("DECIMAL({p},{s})"), data_type.clone()))
        }
        DataType::Dictionary(_, value) => return duckdb_type(value),
        _ => return None,
    };
    Some((declared.to_string(), arrow))
}

fn quoted<'a>(names: impl Iterator<Item = &'a String>) -> String {
    names.map(|n| quote_ident(n)).collect::<Vec<_>>().join(", ")
}
