//! What publishing to every database shares: which tables pqflow may write to, how a table keeps
//! up with its model's columns, and the order of it all. Each database implements `Writer`.
//!
//! The rows are written in one transaction, so readers see the old rows until it commits and a
//! failure leaves them.

use super::DatabaseTable;
use crate::connectors::database::table::LibraryError;
use crate::project::connector::{Rows, Written};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::execution::SendableRecordBatchStream;
use std::future::{poll_fn, Future};
use std::path::Path;

pub(super) type Result<T, E = LibraryError> = std::result::Result<T, E>;

pub(super) struct Column {
    pub(super) name: String,
    /// As the database prints it, to compare with an existing table.
    pub(super) declared: String,
    /// What the values are cast to before they are printed.
    pub(super) arrow: DataType,
}

/// One table of one database, and the connection that writes to it.
pub(super) trait Writer: Send + Sized {
    /// `project` is what a relative path starts from.
    fn connect(to: &DatabaseTable, project: &Path) -> impl Future<Output = Result<Self>> + Send;

    /// An error's text with nothing of the connection in it.
    fn clean(to: &DatabaseTable, error: &str) -> String;

    /// The type a column is declared with, and the Arrow type whose text it reads. `None` when
    /// it has no counterpart.
    fn column_type(data_type: &DataType) -> Option<(String, DataType)>;

    /// Run statements that return nothing.
    fn run(&mut self, sql: &str) -> impl Future<Output = Result<()>> + Send;

    fn begin(&mut self) -> impl Future<Output = Result<()>> + Send {
        self.run("BEGIN")
    }

    fn commit(&mut self) -> impl Future<Output = Result<()>> + Send {
        self.run("COMMIT")
    }

    fn rollback(&mut self) -> impl Future<Output = Result<()>> + Send {
        self.run("ROLLBACK")
    }

    /// The table's comment; `None` when there is no such table.
    fn comment(&mut self) -> impl Future<Output = Result<Option<Option<String>>>> + Send;

    /// Keep other writers out of the table, but not readers, until the transaction ends.
    fn lock(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// The name and declared type of every column.
    fn columns(&mut self) -> impl Future<Output = Result<Vec<(String, String)>>> + Send;

    /// The columns of the primary key.
    fn key(&mut self) -> impl Future<Output = Result<Vec<String>>> + Send;

    fn create(
        &mut self,
        columns: &[Column],
        keys: &[String],
        comment: &str,
    ) -> impl Future<Output = Result<()>> + Send;

    fn add(&mut self, column: &Column) -> impl Future<Output = Result<()>> + Send;

    /// Delete every row, without ending the transaction.
    fn clear(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Write the rows and return how many. One whose key is there already replaces that row.
    fn insert(
        &mut self,
        columns: &[Column],
        keys: &[String],
        rows: SendableRecordBatchStream,
    ) -> impl Future<Output = Result<u64>> + Send;
}

pub(super) async fn write_rows<W: Writer>(
    to: &DatabaseTable,
    rows: Rows<'_>,
) -> anyhow::Result<Written> {
    write::<W>(to, rows)
        .await
        .map_err(|e| anyhow::anyhow!(W::clean(to, &message(e.as_ref()))))
}

/// The error with its causes: a library's own text is often only `db error`.
fn message(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let inner = error.to_string();
        if !text.contains(&inner) {
            text = format!("{text}: {inner}");
        }
        cause = error.source();
    }
    text
}

async fn write<W: Writer>(to: &DatabaseTable, rows: Rows<'_>) -> Result<Written> {
    let columns = columns::<W>(to, rows.all.schema().inner())?;
    let mut writer = W::connect(to, rows.project).await?;
    let written = write_with(&mut writer, &columns, rows).await;
    if written.is_err() {
        // What failed may be the connection; then closing it rolls back.
        let _ = writer.rollback().await;
    }
    written
}

async fn write_with<W: Writer>(
    writer: &mut W,
    columns: &[Column],
    rows: Rows<'_>,
) -> Result<Written> {
    let keys = rows.unique_key;
    writer.begin().await?;
    let exists = prepare(writer, columns, keys, &mark(rows.model)).await?;
    let (rows, replaced) = match rows.changed {
        Some(changed) if exists => (changed, false),
        _ => (rows.all, true),
    };
    if exists && replaced {
        writer.clear().await?;
    }
    let written = writer
        .insert(columns, keys, rows.execute_stream().await?)
        .await?;
    writer.commit().await?;
    Ok(Written {
        rows: written,
        replaced,
    })
}

/// Makes sure that the table is pqflow's and has the columns; returns whether it was there.
async fn prepare<W: Writer>(
    writer: &mut W,
    columns: &[Column],
    keys: &[String],
    mark: &str,
) -> Result<bool> {
    let Some(comment) = writer.comment().await? else {
        writer.create(columns, keys, mark).await?;
        return Ok(false);
    };
    check_mark(comment, mark)?;
    writer.lock().await?;
    // Read again: the table may have been replaced before the lock was granted.
    let comment = writer.comment().await?;
    check_mark(comment.ok_or("the table was dropped meanwhile")?, mark)?;
    let existing = writer.columns().await?;
    check_key(writer.key().await?, keys)?;
    for column in added(columns, &existing)? {
        writer.add(column).await?;
    }
    Ok(true)
}

/// The comment that says a table is pqflow's, and whose.
fn mark(model: &str) -> String {
    format!("Created by pqflow for model {model}; its rows are replaced by every publish")
}

fn check_mark(found: Option<String>, mark: &str) -> Result<(), String> {
    match found {
        Some(comment) if comment == mark => Ok(()),
        Some(comment) if comment.starts_with("Created by pqflow for model ") => Err(format!(
            "the table belongs to another model (its comment is \"{comment}\"); nothing was \
             changed. Publish to another table, or drop this one yourself"
        )),
        _ => Err(
            "the table exists but was not created by pqflow, which only writes to its own \
             tables; nothing was changed. Publish to another table, or drop this one yourself"
                .into(),
        ),
    }
}

fn check_key(mut found: Vec<String>, unique_key: &[String]) -> Result<(), String> {
    let mut wanted = unique_key.to_vec();
    found.sort();
    wanted.sort();
    if found == wanted {
        return Ok(());
    }
    let list = |keys: Vec<String>| match keys.is_empty() {
        true => "none".to_string(),
        false => keys.join(", "),
    };
    Err(format!(
        "the table's primary key ({}) is not the model's unique_key ({}); drop the table \
         yourself and the next run creates it again",
        list(found),
        list(wanted)
    ))
}

/// The model's columns the table does not have. A removed or retyped column fails.
fn added<'a>(
    columns: &'a [Column],
    existing: &[(String, String)],
) -> Result<Vec<&'a Column>, String> {
    let recreate = "drop the table yourself and the next run creates it again";
    for (name, declared) in existing {
        match columns.iter().find(|c| c.name == *name) {
            None => {
                return Err(format!(
                    "the table has a column '{name}' that the model no longer has; {recreate}"
                ))
            }
            Some(column) if column.declared != *declared => {
                return Err(format!(
                    "column '{name}' is {declared} in the table but {} in the model; {recreate}",
                    column.declared
                ))
            }
            Some(_) => {}
        }
    }
    Ok(columns
        .iter()
        .filter(|c| existing.iter().all(|(name, _)| *name != c.name))
        .collect())
}

fn columns<W: Writer>(to: &DatabaseTable, schema: &SchemaRef) -> Result<Vec<Column>, String> {
    let (title, max_name) = (to.kind.kind.title, to.kind.max_name);
    schema
        .fields()
        .iter()
        .map(|field| {
            let name = field.name().clone();
            if name.len() > max_name {
                return Err(format!(
                    "column '{name}' has a name longer than the {max_name} characters {title} \
                     allows"
                ));
            }
            let (declared, arrow) = W::column_type(field.data_type()).ok_or_else(|| {
                format!(
                    "column '{name}' has the type {}, which has no {title} counterpart; cast it \
                     in the model's SQL",
                    field.data_type()
                )
            })?;
            Ok(Column {
                name,
                declared,
                arrow,
            })
        })
        .collect()
}

/// The next batch that has rows.
pub(super) async fn next_batch(
    rows: &mut SendableRecordBatchStream,
) -> Result<Option<RecordBatch>> {
    while let Some(batch) = poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
        let batch = batch?;
        if batch.num_rows() > 0 {
            return Ok(Some(batch));
        }
    }
    Ok(None)
}

/// The batch as one array of texts per column, NULL as `None`.
pub(super) fn texts(columns: &[Column], batch: &RecordBatch) -> Result<Vec<Vec<Option<String>>>> {
    let options = FormatOptions::default();
    columns
        .iter()
        .zip(batch.columns())
        .map(|(column, array)| {
            let array: ArrayRef = cast(array, &column.arrow)?;
            let format = ArrayFormatter::try_new(&array, &options)?;
            (0..array.len())
                .map(|row| {
                    (!array.is_null(row))
                        .then(|| format.value(row).try_to_string())
                        .transpose()
                        .map_err(Into::into)
                })
                .collect()
        })
        .collect()
}
