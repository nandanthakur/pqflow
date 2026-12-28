//! Publishing through an ADBC driver, which loads the rows its own fast way and picks the types of
//! the columns.
//!
//! A load may commit a transaction, or run outside of it, so it goes in a second table. Then
//! plain SQL replaces the rows of the table with those in one transaction. That writes them twice, but it
//! needs nothing that a warehouse lacks. All rows are sent every time.

use super::dialect::{in_schema, Dialect};
use super::hidden::Hidden;
use super::read::Connect;
use crate::connectors::databases::destination::DatabaseTable;
use crate::connectors::databases::shared::replace::{
    added, next_batch, strict_cast, texts_of, Column, LibraryError, Result,
};
use crate::connectors::databases::shared::select::blocking;
use crate::connectors::databases::shared::swap::{Changes, Swapper};
use crate::util::sql::{quote_ident, quote_literal};
use adbc_core::error::Error;
use adbc_core::options::{IngestMode, OptionStatement};
use adbc_core::{Connection, Database, Optionable, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedStatement};
use datafusion::arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::error::ArrowError;
use datafusion::execution::SendableRecordBatchStream;
use std::sync::Arc;
use tokio::sync::mpsc;

/// The batches that wait for the driver.
const WAITING: usize = 2;

pub(crate) struct Publisher {
    connection: ManagedConnection,
    hidden: Arc<Hidden>,
    dialect: &'static Dialect,
    schema: String,
    table: String,
    /// What this publish writes: its columns, those of them that the table lacks, with their
    /// types, and how many rows.
    columns: Vec<String>,
    new: Vec<(String, String)>,
    written: u64,
}

impl Publisher {
    async fn with_statement<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut ManagedStatement) -> std::result::Result<T, Error> + Send + 'static,
    ) -> Result<T> {
        let (mut connection, hidden) = (self.connection.clone(), Arc::clone(&self.hidden));
        blocking(move || {
            let mut statement = connection.new_statement().map_err(|e| hidden.error(&e))?;
            Ok(work(&mut statement).map_err(|e| hidden.error(&e))?)
        })
        .await
    }

    async fn run(&self, sql: String) -> Result<()> {
        self.with_statement(move |statement| {
            statement.set_sql_query(&sql)?;
            statement.execute_update().map(drop)
        })
        .await
    }

    /// The rows of a query for a few texts.
    async fn rows(&self, sql: String) -> Result<Vec<Vec<Option<String>>>> {
        let batches = self.with_statement(move |statement| {
            statement.set_sql_query(&sql)?;
            let rows = statement.execute()?;
            Ok(rows.collect::<std::result::Result<Vec<_>, _>>())
        });
        let mut rows = Vec::new();
        for batch in batches
            .await?
            .map_err(|e| self.hidden.clean(&e.to_string()))?
        {
            let columns = batch.columns().iter().map(texts_of);
            let columns = columns.collect::<Result<Vec<_>>>()?;
            let row = |i: usize| columns.iter().map(|column| column[i].clone()).collect();
            rows.extend((0..batch.num_rows()).map(row));
        }
        Ok(rows)
    }

    /// The rows of a query for a name and a text.
    async fn pairs(&self, sql: String) -> Result<Vec<(String, Option<String>)>> {
        let rows = self.rows(sql).await?.into_iter();
        let pair = |row: Vec<Option<String>>| {
            let mut cells = row.into_iter();
            Some((cells.next()??, cells.next()?))
        };
        let pairs = rows.map(pair).collect::<Option<Vec<_>>>();
        Ok(pairs.ok_or("the driver returned a row without a name")?)
    }

    async fn columns_of(&self, table: &str) -> Result<Vec<(String, String)>> {
        let found = self.pairs((self.dialect.columns)(&self.schema, table));
        let found = found.await?.into_iter();
        Ok(found.map(|(n, t)| (n, t.unwrap_or_default())).collect())
    }

    /// Fails if the table hasn't as many rows as were sent.
    async fn check_count(&self, table: &str) -> Result<()> {
        let table = self.quoted(table);
        let rows = self
            .rows(format!("SELECT CAST(count(*) AS VARCHAR(20)) FROM {table}"))
            .await?;
        let found = rows.into_iter().flatten().flatten().next();
        let sent = self.written.to_string();
        if found.as_ref() == Some(&sent) {
            return Ok(());
        }
        let found = found.unwrap_or_default();
        Err(format!("{sent} rows were sent, but {found} arrived").into())
    }

    async fn load(
        &self,
        table: &str,
        mode: IngestMode,
        rows: Box<dyn RecordBatchReader + Send>,
    ) -> Result<()> {
        let (schema, table) = (self.schema.clone(), table.to_string());
        self.with_statement(move |statement| {
            statement.set_option(OptionStatement::TargetDbSchema, schema.as_str().into())?;
            statement.set_option(OptionStatement::TargetTable, table.as_str().into())?;
            statement.set_option(OptionStatement::IngestMode, mode.into())?;
            statement.bind_stream(rows)?;
            statement.execute_update().map(drop)
        })
        .await
    }

    fn arrow_schema(&self, columns: &[Column]) -> SchemaRef {
        let fields = columns.iter().map(|column| {
            let name = (self.dialect.stored)(&column.name);
            Field::new(name, column.arrow.clone(), true)
        });
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    }

    fn quoted(&self, table: &str) -> String {
        in_schema(&self.schema, table)
    }

    async fn replace(&self, second: &str) -> Result<()> {
        let table = self.quoted(&self.table);
        // Plain SQL, as Snowflake's driver turns autocommit off after it has begun one.
        self.run("BEGIN".into()).await?;
        if let Some(lock) = self.dialect.lock {
            self.run(lock(&table)).await?;
        }
        self.run(format!("DELETE FROM {table}")).await?;
        let columns: Vec<String> = self.columns.iter().map(|c| quote_ident(c)).collect();
        let (columns, second) = (columns.join(", "), self.quoted(second));
        self.run(format!(
            "INSERT INTO {table} ({columns}) SELECT {columns} FROM {second}"
        ))
        .await?;
        self.check_count(&self.table).await?;
        self.run("COMMIT".into()).await
    }
}

impl Swapper for Publisher {
    type Of = super::Adbc;

    const UPDATES: bool = false;
    const MAX_NAME: usize = super::MAX_NAME;

    async fn connect(to: &DatabaseTable<Self::Of>) -> Result<Self> {
        let place = &to.at;
        let (dialect, home) = place.home.as_ref().ok_or("the driver can't publish")?;
        let (schema, table) = match to.table.split_once('.') {
            Some((schema, table)) => ((dialect.stored)(schema), table),
            None => (home.schema.clone(), to.table.as_str()),
        };
        let hidden = Arc::new(Hidden::new(&place.options, &to.table));
        let connect = Connect::new(place, Arc::clone(&hidden));
        let hides = Arc::clone(&hidden);
        let connection = blocking(move || {
            let adbc = connect.database()?;
            let connection = adbc.database.new_connection();
            Ok(connection.map_err(|e| hides.error(&e))?)
        });
        Ok(Self {
            connection: connection.await?,
            hidden,
            dialect,
            schema,
            table: (dialect.stored)(table),
            columns: Vec::new(),
            new: Vec::new(),
            written: 0,
        })
    }

    /// Those of the driver are clean already. The others are pqflow's own, and might have a word of
    /// the connection by chance.
    fn clean(_: &DatabaseTable<Self::Of>, error: &str) -> String {
        error.to_string()
    }

    fn table(&self) -> &str {
        &self.table
    }

    /// The driver declares it.
    fn column_type(data_type: &DataType, _: bool) -> Option<(String, DataType)> {
        Some((String::new(), sent_as(data_type)?))
    }

    async fn marks(&mut self, prefix: &str) -> Result<Vec<(String, Option<String>)>> {
        self.pairs((self.dialect.comments)(&self.schema, prefix))
            .await
    }

    async fn create(
        &mut self,
        second: &str,
        columns: &[Column],
        _: &[String],
        mark: &str,
        replaces: bool,
    ) -> Result<()> {
        let schema = self.arrow_schema(columns);
        let none = RecordBatchIterator::new([], Arc::clone(&schema));
        self.load(second, IngestMode::Create, Box::new(none))
            .await?;
        // A publish that is killed right here leaves an empty table that no other one drops, as
        // nothing says that it is pqflow's.
        let (table, mark) = (self.quoted(second), quote_literal(mark));
        self.run(format!("COMMENT ON TABLE {table} IS {mark}"))
            .await?;
        for field in schema.fields() {
            if let Some(declared) = (self.dialect.declared)(field.data_type()) {
                let name = quote_ident(field.name());
                self.run(format!(
                    "ALTER TABLE {table} ALTER COLUMN {name} TYPE {declared}"
                ))
                .await?;
            }
        }
        let made = self.columns_of(second).await?;
        self.columns = made.iter().map(|(name, _)| name.clone()).collect();
        if replaces {
            let made = made.into_iter().map(|(name, declared)| Column {
                name,
                declared,
                arrow: DataType::Null,
            });
            let made: Vec<Column> = made.collect();
            let existing = self.columns_of(&self.table).await?;
            let new = added(&made, &existing)?.into_iter();
            self.new = new.map(|c| (c.name.clone(), c.declared.clone())).collect();
        }
        Ok(())
    }

    async fn insert(
        &mut self,
        second: &str,
        columns: &[Column],
        _: &[String],
        rows: SendableRecordBatchStream,
    ) -> Result<u64> {
        let schema = self.arrow_schema(columns);
        let (tx, rx) = mpsc::channel(WAITING);
        let reader = Received {
            schema: Arc::clone(&schema),
            rx,
        };
        let load = self.load(second, IngestMode::Append, Box::new(reader));
        let (loaded, sent) = tokio::join!(load, send(tx, schema, columns, rows));
        // First the query's own error, which the driver only repeats.
        self.written = sent?;
        loaded?;
        self.check_count(second).await?;
        Ok(self.written)
    }

    async fn update(
        &mut self,
        _: &str,
        _: &[Column],
        _: &[String],
        _: &str,
        _: Changes,
    ) -> Result<u64> {
        Err("all rows are sent through ADBC".into())
    }

    async fn swap(&mut self, second: &str, replaces: bool) -> Result<()> {
        let table = self.quoted(&self.table);
        if !replaces {
            let from = self.quoted(second);
            let to = (self.dialect.renamed)(&self.schema, &self.table);
            return self.run(format!("ALTER TABLE {from} RENAME TO {to}")).await;
        }
        // Before the transaction, which a change of a table commits in Snowflake. If the rest
        // fails, the old rows have NULL there.
        for (name, declared) in &self.new {
            let name = quote_ident(name);
            self.run(format!("ALTER TABLE {table} ADD COLUMN {name} {declared}"))
                .await?;
        }
        if let Err(error) = self.replace(second).await {
            // What failed may be the connection; then the server rolls back.
            let _ = self.run("ROLLBACK".into()).await;
            return Err(error);
        }
        self.drop(second).await
    }

    async fn drop(&mut self, table: &str) -> Result<()> {
        let table = self.quoted(table);
        self.run(format!("DROP TABLE IF EXISTS {table}")).await
    }
}

/// The batches of the model, for a driver that asks for them on a thread of its own.
struct Received {
    schema: SchemaRef,
    rx: mpsc::Receiver<std::result::Result<RecordBatch, ArrowError>>,
}

impl Iterator for Received {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.rx.blocking_recv()
    }
}

impl RecordBatchReader for Received {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Hands the rows to the driver and returns how many. It gets an error of the query too, or it
/// would take the rows before it for all.
async fn send(
    tx: mpsc::Sender<std::result::Result<RecordBatch, ArrowError>>,
    schema: SchemaRef,
    columns: &[Column],
    mut rows: SendableRecordBatchStream,
) -> Result<u64> {
    let mut sent = 0;
    loop {
        let batch = match next_batch(&mut rows).await {
            Ok(None) => return Ok(sent),
            Ok(Some(batch)) => cast(&schema, columns, &batch),
            Err(error) => Err(error),
        };
        let (batch, error) = match batch {
            Ok(batch) => (Ok(batch), None),
            Err(error) => {
                let failed = ArrowError::ComputeError("the model's query failed".into());
                (Err(failed), Some(error))
            }
        };
        sent += batch.as_ref().map_or(0, |b| b.num_rows() as u64);
        let stopped = tx.send(batch).await.is_err();
        if let Some(error) = error {
            return Err(error);
        }
        if stopped {
            // The driver says why, or the count shows that rows are missing.
            return Ok(sent);
        }
    }
}

fn cast(
    schema: &SchemaRef,
    columns: &[Column],
    batch: &RecordBatch,
) -> Result<RecordBatch, LibraryError> {
    let arrays = columns.iter().zip(batch.columns());
    let arrays = arrays.map(|(column, array)| strict_cast(array, &column.arrow));
    let arrays = arrays.collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), arrays)?)
}

/// The type a column is sent as: one that every driver declares, and that loses nothing.
fn sent_as(data_type: &DataType) -> Option<DataType> {
    Some(match data_type {
        DataType::Boolean
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64 => data_type.clone(),
        DataType::Int8 | DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Float16 => DataType::Float32,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            DataType::Utf8
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => DataType::Binary,
        DataType::Date32 | DataType::Date64 => DataType::Date32,
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
        DataType::Timestamp(_, zone) => {
            let zone = zone.as_ref().map(|_| "UTC".into());
            DataType::Timestamp(TimeUnit::Microsecond, zone)
        }
        // More digits than any warehouse has.
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s)
            if *p <= 38 && *s >= 0 =>
        {
            DataType::Decimal128(*p, *s)
        }
        DataType::Dictionary(_, value) => return sent_as(value),
        _ => return None,
    })
}
