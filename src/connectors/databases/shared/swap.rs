//! Publishing to a database that can't replace a table's rows in one transaction, or whose driver
//! can't load them in one. The rows go in
//! a second table next to it, which then takes its place, so readers see the old table until all
//! the new rows are there, and a failure leaves it.
//!
//! When the rows that a run added or changed are known, only they are sent: the server copies the
//! others itself (`Swapper::update`). One that can't gets all rows.
//!
//! The second table has pqflow's mark too: the next publish finds the one that a killed publish
//! left, and drops it.

use super::replace::{check_mark, columns, mark, message, Column, LibraryError, Result};
use crate::connectors::databases::destination::{DatabaseTable, Writes};
use crate::connectors::databases::Database;
use crate::project::connector::{Rows, Written};
use datafusion::arrow::datatypes::DataType;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::prelude::DataFrame;
use std::future::Future;
use std::time::{SystemTime, UNIX_EPOCH};

/// Between the table's name and what tells one publish from another.
const ASIDE: &str = "__pqflow_";
/// How many tell one publish from another.
const DIGITS: usize = 16;

/// What a run did to the rows that the table holds.
pub(crate) struct Changes {
    /// The rows that are new or changed.
    pub(crate) newer: DataFrame,
    /// The keys of the rows that went away.
    pub(crate) deleted: Option<DataFrame>,
}

/// One database, and the connection that writes to one of its tables. Tables are named without
/// their schema.
pub(crate) trait Swapper: Send + Sized {
    type Of: Database;

    /// Whether `update` can work; otherwise it isn't tried.
    const UPDATES: bool = true;

    /// The longest name of a table, when the destination's `max_name` leaves no room for what the
    /// second table's name has more.
    const MAX_NAME: usize = usize::MAX;

    fn connect(to: &DatabaseTable<Self::Of>) -> impl Future<Output = Result<Self>> + Send;

    /// An error's text with nothing of the connection in it.
    fn clean(to: &DatabaseTable<Self::Of>, error: &str) -> String;

    /// The table that is published to.
    fn table(&self) -> &str;

    /// As in `replace::Writer`.
    fn column_type(data_type: &DataType, key: bool) -> Option<(String, DataType)>;

    /// The tables whose names start with `prefix`, each with its mark if it has any.
    fn marks(
        &mut self,
        prefix: &str,
    ) -> impl Future<Output = Result<Vec<(String, Option<String>)>>> + Send;

    /// Create the second table, with a mark. `replaces`: the table is there already, so check
    /// its columns, and keep what a user added to it, such as an index.
    fn create(
        &mut self,
        second: &str,
        columns: &[Column],
        keys: &[String],
        mark: &str,
        replaces: bool,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Write the rows to the second table and return how many.
    fn insert(
        &mut self,
        second: &str,
        columns: &[Column],
        keys: &[String],
        rows: SendableRecordBatchStream,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Fill the second table, which `create` has just made, with the rows that the table has and
    /// then the newer ones, in place of those with the same `keys` if there are any, and without the
    /// deleted ones. Only the changes are sent; returns how many there are. Fails when the server or the login can't do it; the second table is dropped then.
    fn update(
        &mut self,
        second: &str,
        columns: &[Column],
        keys: &[String],
        mark: &str,
        changes: Changes,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Put the second table in the place of the table, in one step, and drop the old one. Fails
    /// when there is a table that it doesn't replace.
    fn swap(&mut self, second: &str, replaces: bool) -> impl Future<Output = Result<()>> + Send;

    /// Drop a table, if it is there.
    fn drop(&mut self, table: &str) -> impl Future<Output = Result<()>> + Send;
}

pub(crate) const fn writes<S: Swapper + 'static>() -> Writes<S::Of> {
    Writes {
        rows: |to, rows| Box::pin(write_rows::<S>(to, rows)),
        drop: |to, _, model| Box::pin(drop_marked::<S>(to, model)),
    }
}

async fn drop_marked<S: Swapper>(to: &DatabaseTable<S::Of>, model: &str) -> anyhow::Result<bool> {
    let dropped = async {
        let mark = mark(model);
        let mut database = to.waits.connecting(S::connect(to)).await?;
        let is_there = is_ours(&mut database, &mark).await?;
        drop_left(&mut database, &mark).await?;
        if is_there {
            let table = database.table().to_string();
            database.drop(&table).await?;
        }
        Ok(is_there)
    };
    dropped
        .await
        .map_err(|e: LibraryError| anyhow::anyhow!(S::clean(to, &message(e.as_ref()))))
}

pub(crate) async fn write_rows<S: Swapper>(
    to: &DatabaseTable<S::Of>,
    rows: Rows<'_>,
) -> anyhow::Result<Written> {
    write::<S>(to, rows)
        .await
        .map_err(|e| anyhow::anyhow!(S::clean(to, &message(e.as_ref()))))
}

async fn write<S: Swapper>(to: &DatabaseTable<S::Of>, rows: Rows<'_>) -> Result<Written> {
    let schema = rows.all.schema().inner();
    let columns = columns(to, schema, rows.unique_key, S::column_type)?;
    let mark = mark(rows.model);
    let mut database = to.waits.connecting(S::connect(to)).await?;
    let replaces = is_ours(&mut database, &mark).await?;
    let aside = drop_left(&mut database, &mark).await?;
    let second = format!("{aside}{:0DIGITS$x}", nanoseconds());
    let written = fill(&mut database, &second, &columns, rows, &mark, replaces).await;
    if written.is_err() {
        // What failed may be the connection; then the next publish drops it.
        let _ = database.drop(&second).await;
    }
    written
}

/// Drop the second tables that killed publishes left. Returns what their names start with.
async fn drop_left<S: Swapper>(database: &mut S, mark: &str) -> Result<String> {
    // Those of two tables can start alike when they are cut. The marks tell them apart.
    let room = S::MAX_NAME - ASIDE.len() - DIGITS;
    let start: String = database.table().chars().take(room).collect();
    let aside = format!("{start}{ASIDE}");
    for (left, found) in database.marks(&aside).await? {
        if found.as_deref() == Some(mark) {
            database.drop(&left).await?;
        }
    }
    Ok(aside)
}

async fn fill<S: Swapper>(
    database: &mut S,
    second: &str,
    columns: &[Column],
    rows: Rows<'_>,
    mark: &str,
    replaces: bool,
) -> Result<Written> {
    let keys = rows.unique_key;
    database
        .create(second, columns, keys, mark, replaces)
        .await?;
    let newer = rows
        .changed
        .or(rows.appended)
        .filter(|_| replaces && S::UPDATES);
    let updated = match newer {
        Some(newer) => {
            let deleted = rows.deleted;
            let changes = Changes { newer, deleted };
            let updated = database.update(second, columns, keys, mark, changes).await;
            if updated.is_err() {
                // Such as for a login that may not delete rows, which sending all rows doesn't
                // need. If something else is wrong, that fails too, and says so.
                database.drop(second).await?;
                database
                    .create(second, columns, keys, mark, replaces)
                    .await?;
            }
            updated.ok()
        }
        None => None,
    };
    let written = match updated {
        Some(rows) => Written {
            rows,
            replaced: false,
        },
        None => {
            let stream = rows.all.execute_stream().await?;
            Written {
                rows: database.insert(second, columns, keys, stream).await?,
                replaced: true,
            }
        }
    };
    // Asked again: the swap drops what is there now.
    if is_ours(database, mark).await? != replaces {
        return Err("the table was created or dropped meanwhile".into());
    }
    database.swap(second, replaces).await?;
    Ok(written)
}

/// Whether the table is there; fails when it is not this model's.
async fn is_ours<S: Swapper>(database: &mut S, mark: &str) -> Result<bool> {
    let table = database.table().to_string();
    let found = database.marks(&table).await?;
    match found.into_iter().find(|(name, _)| *name == table) {
        Some((_, found)) => {
            check_mark(found, mark)?;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// Different for every publish: one that drops another's second table must not be sent the rest
/// of the other's rows.
fn nanoseconds() -> u128 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |time| time.as_nanos())
}
