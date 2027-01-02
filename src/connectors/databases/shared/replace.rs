//! What publishing to every database shares: which tables pqflow may write to, how a table keeps
//! up with its model's columns, and the order of it all. Each database implements `Writer`.
//!
//! The rows are written in one transaction, so readers see the old rows until it commits and a
//! failure leaves them.

use crate::connectors::databases::destination::{DatabaseTable, Writes};
use crate::connectors::databases::Database;
use crate::project::connector::{Rows, Written};
use crate::util::column_types::as_text_advice;
use anyhow::Context;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::execution::SendableRecordBatchStream;
use std::future::{poll_fn, Future};
use std::path::Path;

/// What the client libraries' functions take and return.
pub(crate) type LibraryError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type Result<T, E = LibraryError> = std::result::Result<T, E>;

#[derive(Clone)]
pub(crate) struct Column {
    pub(crate) name: String,
    /// As the database prints it, to compare with an existing table.
    pub(crate) declared: String,
    /// What the values are cast to before they are printed.
    pub(crate) arrow: DataType,
}

/// One table of one database, and the connection that writes to it.
pub(crate) trait Writer: Send + Sized {
    type Of: Database;

    /// Creating or altering a table commits by itself, so it comes before the transaction. A
    /// publish that fails after it leaves an empty table or a new column of NULLs, and the old
    /// rows.
    const DDL_COMMITS: bool = false;

    /// `project` is what a relative path starts from.
    fn connect(
        to: &DatabaseTable<Self::Of>,
        project: &Path,
    ) -> impl Future<Output = Result<Self>> + Send;

    /// Write to `table` from here on, a name as a model's `publish` has it.
    fn turn_to(&mut self, table: &str);

    /// An error's text with nothing of the connection in it.
    fn clean(to: &DatabaseTable<Self::Of>, project: &Path, error: &str) -> String;

    /// The name of a column in the table.
    fn stored_name(name: &str) -> String {
        name.to_string()
    }

    /// The type a column is declared with, and the Arrow type whose text it reads. `None` when
    /// it has no counterpart. `key`: the column is part of the primary key.
    fn column_type(data_type: &DataType, key: bool) -> Option<(String, DataType)>;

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

    /// Keep other publishes out of the table, but not readers, until this one ends.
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

    /// Delete the rows with these keys and return how many keys there were. `keys` are the
    /// columns of the primary key, and of `rows`.
    fn delete(
        &mut self,
        keys: &[Column],
        rows: SendableRecordBatchStream,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// The table's name as SQL has it.
    fn quoted(&self) -> &str;

    /// Drop the table.
    fn drop_table(&mut self) -> impl Future<Output = Result<()>> + Send {
        async {
            let sql = format!("DROP TABLE {}", self.quoted());
            self.run(&sql).await
        }
    }

    /// After the transaction, when it may have erased a person: see that nobody can read the
    /// deleted rows in the database's file. For a database whose file is handed around.
    fn wipe_deleted(&mut self) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
}

/// The columns with the names `keys`, in their order.
pub(crate) fn key_columns(columns: &[Column], keys: &[String]) -> Vec<Column> {
    let column = |key: &String| columns.iter().find(|c| c.name == *key).cloned();
    keys.iter().filter_map(column).collect()
}

pub(crate) const fn writes<W: Writer + 'static>() -> Writes<W::Of> {
    Writes {
        rows: |to, rows| Box::pin(write_rows::<W>(to, rows)),
        drop: |to, project, model| Box::pin(drop_marked::<W>(to, project, model)),
    }
}

async fn drop_marked<W: Writer>(
    to: &DatabaseTable<W::Of>,
    project: &Path,
    model: &str,
) -> anyhow::Result<bool> {
    let dropped = async {
        let mut writer = to.waits.connecting(W::connect(to, project)).await?;
        let dropped = drop_with(&mut writer, &mark(model)).await;
        if dropped.is_err() {
            // What failed may be the connection; then closing it rolls back.
            let _ = writer.rollback().await;
        }
        dropped
    };
    dropped
        .await
        .map_err(|e: LibraryError| anyhow::anyhow!(W::clean(to, project, &message(e.as_ref()))))
}

async fn drop_with<W: Writer>(writer: &mut W, mark: &str) -> Result<bool> {
    // Before the transaction: beginning one can lock the table, which has to be there then.
    let Some(comment) = writer.comment().await? else {
        return Ok(false);
    };
    check_mark(comment, mark)?;
    writer.begin().await?;
    writer.lock().await?;
    // Read again: the table may have been replaced before the lock was granted.
    let comment = writer.comment().await?;
    check_mark(comment.ok_or("the table was dropped meanwhile")?, mark)?;
    writer.drop_table().await?;
    writer.commit().await?;
    Ok(true)
}

pub(crate) async fn write_rows<W: Writer>(
    to: &DatabaseTable<W::Of>,
    rows: Rows<'_>,
) -> anyhow::Result<Written> {
    let written = write_tables::<W>(to, vec![(&to.table, rows)]).await?;
    written.into_iter().next().context("nothing was written")
}

/// Write several tables in one transaction, all of them in the database of `to`.
pub(crate) async fn write_tables<W: Writer>(
    to: &DatabaseTable<W::Of>,
    tables: Vec<(&str, Rows<'_>)>,
) -> anyhow::Result<Vec<Written>> {
    let project = tables.first().context("no table to write")?.1.project;
    write::<W>(to, project, tables)
        .await
        .map_err(|e| anyhow::anyhow!(W::clean(to, project, &message(e.as_ref()))))
}

/// The error with its causes: a library's own text is often only `db error`.
pub(crate) fn message(error: &(dyn std::error::Error + 'static)) -> String {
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

/// The rows of one table, and how it stores them.
struct Table<'a> {
    name: &'a str,
    columns: Vec<Column>,
    keys: Vec<String>,
    mark: String,
    rows: Rows<'a>,
}

impl<'a> Table<'a> {
    fn of<W: Writer>(
        to: &DatabaseTable<W::Of>,
        name: &'a str,
        rows: Rows<'a>,
    ) -> Result<Self, String> {
        let schema = rows.all.schema().inner();
        let mut columns = columns(to, schema, rows.unique_key, W::column_type)?;
        for column in &mut columns {
            column.name = W::stored_name(&column.name);
        }
        Ok(Self {
            name,
            columns,
            keys: rows.unique_key.iter().map(|k| W::stored_name(k)).collect(),
            mark: mark(rows.model),
            rows,
        })
    }
}

async fn write<W: Writer>(
    to: &DatabaseTable<W::Of>,
    project: &Path,
    tables: Vec<(&str, Rows<'_>)>,
) -> Result<Vec<Written>> {
    let is_alone = tables.len() == 1;
    let named = |name: &str, e: LibraryError| match is_alone {
        true => e,
        false => format!("table {name}: {}", message(e.as_ref())).into(),
    };
    let tables = tables
        .into_iter()
        .map(|(name, rows)| Table::of::<W>(to, name, rows).map_err(|e| named(name, e.into())))
        .collect::<Result<Vec<_>>>()?;
    let mut writer = to.waits.connecting(W::connect(to, project)).await?;
    let written = write_with(&mut writer, tables, named).await;
    if written.is_err() {
        // What failed may be the connection; then closing it rolls back.
        let _ = writer.rollback().await;
    }
    written
}

async fn write_with<W: Writer>(
    writer: &mut W,
    tables: Vec<Table<'_>>,
    named: impl Fn(&str, LibraryError) -> LibraryError + Send + Sync,
) -> Result<Vec<Written>> {
    if !W::DDL_COMMITS {
        writer.begin().await?;
    }
    let mut prepared = Vec::with_capacity(tables.len());
    for table in tables {
        writer.turn_to(table.name);
        let exists = prepare(writer, &table.columns, &table.keys, &table.mark).await;
        prepared.push((exists.map_err(|e| named(table.name, e))?, table));
    }
    if W::DDL_COMMITS {
        writer.begin().await?;
    }
    let mut written = Vec::with_capacity(prepared.len());
    let mut may_have_erased = false;
    for (exists, table) in prepared {
        let name = table.name;
        writer.turn_to(name);
        let can_erase = table.rows.can_erase;
        let wrote = write_table(writer, table, exists).await;
        let wrote = wrote.map_err(|e| named(name, e))?;
        may_have_erased |= can_erase && wrote.replaced;
        written.push(wrote);
    }
    writer.commit().await?;
    if may_have_erased {
        writer.wipe_deleted().await?;
    }
    Ok(written)
}

async fn write_table<W: Writer>(writer: &mut W, table: Table<'_>, exists: bool) -> Result<Written> {
    let (columns, keys, rows) = (&table.columns, table.keys.as_slice(), table.rows);
    let (rows, deleted, replaced) = match rows.changed.or(rows.appended) {
        Some(newer) if exists => (newer, rows.deleted, false),
        _ => (rows.all, None, true),
    };
    if exists && replaced {
        writer.clear().await?;
    }
    let mut written = 0;
    if let Some(deleted) = deleted {
        let deleted = deleted.execute_stream().await?;
        written += writer.delete(&key_columns(columns, keys), deleted).await?;
    }
    written += writer
        .insert(columns, keys, rows.execute_stream().await?)
        .await?;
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
pub(crate) fn mark(model: &str) -> String {
    format!("Created by pqflow for model {model}; its rows are replaced by every publish")
}

pub(crate) fn check_mark(found: Option<String>, mark: &str) -> Result<(), String> {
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

pub(crate) fn check_key(mut found: Vec<String>, unique_key: &[String]) -> Result<(), String> {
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
pub(crate) fn added<'a>(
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

/// The columns of the table a model's rows go in; `column_type` is as `Writer` has it.
pub(crate) fn columns<D: Database>(
    to: &DatabaseTable<D>,
    schema: &SchemaRef,
    keys: &[String],
    column_type: fn(&DataType, bool) -> Option<(String, DataType)>,
) -> Result<Vec<Column>, String> {
    let (title, max_name) = (D::TITLE, to.how.max_name);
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
            let key = keys.contains(&name);
            let (declared, arrow) = column_type(field.data_type(), key).ok_or_else(|| {
                format!(
                    "column '{name}' has the type {}, which has no {title} counterpart; {}",
                    field.data_type(),
                    as_text_advice(&name, field.data_type())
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
pub(crate) async fn next_batch(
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

/// The rows of a query as texts.
#[cfg(feature = "mysql")]
pub(crate) async fn rows_of(
    mut rows: SendableRecordBatchStream,
) -> Result<Vec<Vec<Option<String>>>> {
    let mut read = Vec::new();
    while let Some(batch) = next_batch(&mut rows).await? {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(texts_of)
            .collect::<Result<_>>()?;
        read.extend((0..batch.num_rows()).map(|i| columns.iter().map(|c| c[i].clone()).collect()));
    }
    Ok(read)
}

/// A cast that fails on a value the type can't hold; by default that value becomes NULL.
pub(crate) fn strict_cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(cast_with_options(array, to, &options)?)
}

/// The batch as one array of texts per column, NULL as `None`.
#[cfg_attr(
    not(any(
        feature = "postgres",
        feature = "mysql",
        feature = "duckdb",
        feature = "mssql",
        feature = "oracle"
    )),
    allow(dead_code)
)]
pub(crate) fn texts(columns: &[Column], batch: &RecordBatch) -> Result<Vec<Vec<Option<String>>>> {
    columns
        .iter()
        .zip(batch.columns())
        .map(|(column, array)| texts_of(&strict_cast(array, &column.arrow)?))
        .collect()
}

pub(crate) fn texts_of(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    let options = FormatOptions::default();
    let format = ArrayFormatter::try_new(array, &options)?;
    (0..array.len())
        .map(|row| {
            (!array.is_null(row))
                .then(|| format.value(row).try_to_string())
                .transpose()
                .map_err(Into::into)
        })
        .collect()
}

#[cfg(any(feature = "mysql", feature = "duckdb", feature = "mssql"))]
pub(crate) use values::{groups, insert_values};

/// For the databases that take rows as `VALUES (?, ?), (?, ?)`, each value a text.
#[cfg(any(feature = "mysql", feature = "duckdb", feature = "mssql"))]
mod values {
    use super::Column;

    /// Below the 1,000 rows that SQL Server takes in one `VALUES`.
    const MOST_ROWS: usize = 500;
    /// Below the size of a statement that a server takes: 16 MB for an old MySQL.
    const MOST_BYTES: usize = 4 * 1024 * 1024;

    /// The rows of a batch, given by column, in groups that one statement takes. Each group has
    /// its values row by row.
    pub(crate) fn groups(
        mut texts: Vec<Vec<Option<String>>>,
        most_values: usize,
    ) -> Vec<Vec<Option<String>>> {
        let most_rows = (most_values / texts.len().max(1)).clamp(1, MOST_ROWS);
        let mut groups = Vec::new();
        let (mut group, mut rows, mut bytes) = (Vec::new(), 0, 0);
        for row in 0..texts.first().map_or(0, Vec::len) {
            let cells: Vec<Option<String>> = texts.iter_mut().map(|c| c[row].take()).collect();
            let size: usize = cells.iter().flatten().map(String::len).sum();
            if rows == most_rows || (rows > 0 && bytes + size > MOST_BYTES) {
                groups.push(std::mem::take(&mut group));
                (rows, bytes) = (0, 0);
            }
            group.extend(cells);
            (rows, bytes) = (rows + 1, bytes + size);
        }
        if rows > 0 {
            groups.push(group);
        }
        groups
    }

    /// `(<value>, <value>), (<value>, <value>)`; `value` is given a column and how many values
    /// come before it.
    pub(crate) fn insert_values(
        columns: &[Column],
        rows: usize,
        value: impl Fn(&Column, usize) -> String,
    ) -> String {
        let rows: Vec<String> = (0..rows)
            .map(|row| {
                let first = row * columns.len();
                let cells = columns.iter().enumerate();
                let cells: Vec<String> = cells.map(|(i, c)| value(c, first + i)).collect();
                format!("({})", cells.join(", "))
            })
            .collect();
        rows.join(", ")
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn column(values: &[&str]) -> Vec<Option<String>> {
            values.iter().map(|v| Some(v.to_string())).collect()
        }

        #[test]
        fn groups_hold_whole_rows_within_the_limits() {
            let texts = vec![column(&["1", "2", "3"]), column(&["a", "b", "c"])];
            assert_eq!(
                groups(texts.clone(), 5),
                [column(&["1", "a", "2", "b"]), column(&["3", "c"])]
            );
            // A row that is too large for the limit still goes, alone.
            assert_eq!(groups(texts, 1).len(), 3);
            let long = "x".repeat(MOST_BYTES);
            let lengths: Vec<usize> = groups(vec![column(&["1", &long, "2", "3"])], 100)
                .iter()
                .map(Vec::len)
                .collect();
            assert_eq!(lengths, [1, 1, 2]);
            assert!(groups(vec![vec![]], 100).is_empty());
        }
    }
}
