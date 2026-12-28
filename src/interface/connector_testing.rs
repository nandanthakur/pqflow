//! What a correct source or destination does, as checks that its author calls in a test. They
//! use only the traits, and pqflow's own connectors pass them too.
//!
//! `source` compares what a source answers with the same query over all its rows in memory, as a
//! filter or a limit that the server applies must not change the result. `destination` writes a
//! small table in every way that a run does, reads it back, and lets a write fail halfway.

use crate::project::connector::{Destination, Opening, Rows, Source};
use crate::util::column_types::comparable;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::{ident, lit, DataFrame, Expr, SessionContext};
use std::future::Future;
use std::path::Path;
use std::sync::Arc;

/// Check that `source` gives the right rows, whatever part of them a query asks for: every
/// column alone, their number, limits, and filters on each column with values from the table.
/// `project` is the folder that relative paths start from. The rows must not change meanwhile.
///
/// Returns all the rows, to compare with what should be there. A table with a few rows that has
/// a NULL and every type of the service finds the most.
pub async fn source(source: &dyn Source, project: &Path) -> Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let table = source.open(Opening::new("checked", project)).await;
    let table = table.context("opening the source")?;
    let schema = table.schema();
    let read = ctx.read_table(Arc::clone(&table))?;
    let rows = read.clone().collect().await.context("reading all rows")?;
    for batch in &rows {
        same_columns(&schema, &batch.schema())?;
    }
    let memory = MemTable::try_new(rows_schema(&rows, &schema), vec![rows.clone()])?;
    let right = ctx.read_table(Arc::new(memory))?;

    let columns: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let reversed: Vec<_> = columns.iter().rev().copied().collect();
    compare("the columns the other way round", &read, &right, |df| {
        df.select_columns(&reversed)
    })
    .await?;
    for column in &columns {
        let what = format!("only the column \"{column}\"");
        compare(&what, &read, &right, |df| df.select_columns(&[column])).await?;
    }
    let count = read.clone().count().await.context("counting the rows")?;
    let total: usize = rows.iter().map(RecordBatch::num_rows).sum();
    ensure!(
        count == total,
        "count(*) is {count}, but there are {total} rows"
    );

    let mut filters = Vec::new();
    for (at, column) in columns.iter().enumerate() {
        filters.extend(filters_on(column, &rows, at)?);
    }
    for (first, second) in filters.iter().zip(filters.iter().skip(7)).step_by(5) {
        filters_both(&read, &right, first, second).await?;
    }
    for filter in &filters {
        let what = format!("the filter {filter}");
        compare(&what, &read, &right, |df| df.filter(filter.clone())).await?;
        limited(&read, &right, filter).await?;
    }
    Ok(rows)
}

/// Joined by AND and OR, without the columns of the filter in the result.
async fn filters_both(read: &DataFrame, right: &DataFrame, a: &Expr, b: &Expr) -> Result<()> {
    let last = read.schema().fields().len().saturating_sub(1);
    let last = read.schema().field(last).name().clone();
    for filter in [a.clone().and(b.clone()), a.clone().or(b.clone())] {
        let what = format!("\"{last}\" with the filter {filter}");
        compare(&what, read, right, |df| {
            df.filter(filter.clone())?.select_columns(&[last.as_str()])
        })
        .await?;
    }
    Ok(())
}

/// A limit may keep any of the rows, so only their number and that they match can be checked.
async fn limited(read: &DataFrame, right: &DataFrame, filter: &Expr) -> Result<()> {
    let what = || format!("the filter {filter} with a limit");
    let all = texts(right.clone().filter(filter.clone())?).await?;
    let some = read.clone().filter(filter.clone())?.limit(0, Some(1))?;
    let some = texts(some).await.with_context(what)?;
    ensure!(
        some.len() == all.len().min(1) && some.iter().all(|row| all.contains(row)),
        "{} gives {some:?}, which is not one of {all:?}",
        what()
    );
    Ok(())
}

async fn compare(
    what: &str,
    read: &DataFrame,
    right: &DataFrame,
    query: impl Fn(DataFrame) -> datafusion::error::Result<DataFrame>,
) -> Result<()> {
    let wanted = texts(query(right.clone())?).await?;
    let got = texts(query(read.clone())?).await;
    let got = got.with_context(|| format!("reading {what}"))?;
    ensure!(
        got == wanted,
        "{what} gives {got:?}, but the rows of the table give {wanted:?}"
    );
    Ok(())
}

/// Comparisons of the column number `at` with values that it has.
fn filters_on(name: &str, rows: &[RecordBatch], at: usize) -> Result<Vec<Expr>> {
    let column = || ident(name);
    let mut filters = vec![column().is_null(), column().is_not_null()];
    let mut values = Vec::new();
    for batch in rows {
        let array = batch.column(at);
        if array.data_type().is_nested() {
            return Ok(filters);
        }
        for row in 0..batch.num_rows() {
            let value = ScalarValue::try_from_array(array, row)?;
            if !value.is_null() && !values.contains(&value) {
                values.push(value);
            }
        }
    }
    let Some(last) = values.last().cloned() else {
        return Ok(filters);
    };
    let picked = [values[0].clone(), values[values.len() / 2].clone(), last];
    let literal = |value: &ScalarValue| lit(value.clone());
    if !matches!(values[0], ScalarValue::Boolean(_)) {
        for value in &picked {
            let value = literal(value);
            filters.extend([
                column().lt(value.clone()),
                column().lt_eq(value.clone()),
                column().gt(value.clone()),
                column().gt_eq(value),
            ]);
        }
    }
    for value in &picked {
        filters.extend([column().eq(literal(value)), column().not_eq(literal(value))]);
        if let Some(Some(text)) = value.try_as_str() {
            let start: String = text.chars().take(1).collect();
            // These have a meaning of their own in LIKE.
            if !["%", "_", "\\"].contains(&start.as_str()) {
                filters.push(column().like(lit(format!("{start}%"))));
            }
        }
    }
    let list: Vec<_> = picked.iter().map(literal).collect();
    filters.push(column().in_list(list.clone(), false));
    filters.push(column().in_list(list, true));
    Ok(filters)
}

/// The type of the batches where it differs from the table's only in how text is laid out.
fn rows_schema(rows: &[RecordBatch], table: &SchemaRef) -> SchemaRef {
    rows.first().map_or(Arc::clone(table), RecordBatch::schema)
}

fn same_columns(table: &SchemaRef, rows: &SchemaRef) -> Result<()> {
    let columns = |schema: &SchemaRef| -> Vec<(String, DataType)> {
        let fields = schema.fields().iter();
        fields
            .map(|f| (f.name().clone(), comparable(f.data_type())))
            .collect()
    };
    let (table, rows) = (columns(table), columns(rows));
    ensure!(
        table == rows,
        "the table says it has the columns {table:?}, but its rows have {rows:?}"
    );
    Ok(())
}

/// Each row as text, in one order whatever the order of the table.
async fn texts(rows: DataFrame) -> Result<Vec<Vec<Option<String>>>> {
    let options = FormatOptions::default();
    let mut texts = Vec::new();
    for batch in rows.collect().await? {
        let columns = batch.columns().iter();
        let columns = columns.map(|c| Ok((c, ArrayFormatter::try_new(c.as_ref(), &options)?)));
        let columns: Vec<_> = columns.collect::<Result<_>>()?;
        for row in 0..batch.num_rows() {
            let row = columns.iter().map(|(column, text)| {
                let is_null = column.is_null(row);
                (!is_null).then(|| text.value(row).to_string())
            });
            texts.push(row.collect());
        }
    }
    texts.sort();
    Ok(texts)
}

/// The columns that `destination` writes: a key, a number, a text, and a name that has to be
/// quoted.
const COLUMNS: [&str; 4] = ["id", "n", "name", "Odd name"];

type Row = (i64, Option<i64>, Option<&'static str>);

const FIRST: [Row; 3] = [
    (1, Some(10), Some("it's \"q\", a|b")),
    (2, None, None),
    (3, Some(-30), Some("å 資料 😀")),
];

/// Check that `destination` keeps its table right when all rows are replaced, when only the
/// changed ones are updated, when rows come twice, when there are none, and when a write fails
/// halfway. `project` is the folder that relative paths start from. The table must not exist
/// yet, or be one that the destination made.
///
/// `read` reads the table back, with the columns `id`, `n`, `name` and `Odd name`: the first two
/// are whole numbers and the others text.
pub async fn destination<F>(
    destination: &dyn Destination,
    project: &Path,
    read: impl Fn() -> F,
) -> Result<()>
where
    F: Future<Output = Result<Vec<RecordBatch>>>,
{
    destination.check().context("check() of the destination")?;
    let table = Table {
        destination,
        project,
        read,
    };
    table.replace("the first rows", &FIRST).await?;
    table.replace("the same rows again", &FIRST).await?;
    let second = [(3, Some(3), Some("three")), (4, Some(4), Some("four"))];
    table.replace("other rows", &second).await?;

    let changed = [(4, None, Some("changed")), (5, Some(5), None)];
    let all = [second[0], changed[0], changed[1]];
    table.update("changed rows", &all, &changed).await?;
    table
        .update("the changed rows again", &all, &changed)
        .await?;
    table.update("no changed rows", &all, &[]).await?;
    let all = match destination.deletes() {
        true => {
            let (left, changed) = (
                [changed[0], (6, Some(6), Some("six"))],
                [(6, Some(6), Some("six"))],
            );
            table
                .delete(&left, &changed, &[second[0], (5, None, None)])
                .await?;
            left.to_vec()
        }
        false => all.to_vec(),
    };

    table.fail(&all, false).await?;
    table.fail(&all, true).await?;
    table.replace("rows after a failure", &FIRST).await?;
    table.replace("no rows", &[]).await
}

struct Table<'a, R> {
    destination: &'a dyn Destination,
    project: &'a Path,
    read: R,
}

impl<F, R> Table<'_, R>
where
    F: Future<Output = Result<Vec<RecordBatch>>>,
    R: Fn() -> F,
{
    async fn replace(&self, what: &str, rows: &[Row]) -> Result<()> {
        let written = self.write(what, frame(rows)?, None).await?;
        ensure!(
            written == (rows.len() as u64, true),
            "after writing {what}, `Written` has (rows, replaced) = {written:?}, not {:?}",
            (rows.len(), true)
        );
        self.holds(what, rows).await
    }

    async fn update(&self, what: &str, all: &[Row], changed: &[Row]) -> Result<()> {
        self.write(what, frame(all)?, Some(frame(changed)?)).await?;
        self.holds(what, all).await
    }

    /// Changed rows together with the keys of `deleted`, which are gone.
    async fn delete(&self, all: &[Row], changed: &[Row], deleted: &[Row]) -> Result<()> {
        let keys = frame(deleted)?.select_columns(&["id"])?;
        for what in [
            "changed and deleted rows",
            "the same changed and deleted rows again",
        ] {
            let rows = (frame(all)?, Some(frame(changed)?));
            self.write_with(what, rows, Some(keys.clone())).await?;
            self.holds(what, all).await?;
        }
        Ok(())
    }

    /// Write rows that end with an error, after which the table must be as it was.
    async fn fail(&self, old: &[Row], only_changed: bool) -> Result<()> {
        let what = match only_changed {
            true => "changed rows that fail halfway",
            false => "rows that fail halfway",
        };
        let new: Vec<Row> = (100..200).map(|id| (id, Some(id), Some("new"))).collect();
        let failing = || {
            let rows = Failing(batch(&new)?);
            let table = StreamingTable::try_new(rows.0.schema(), vec![Arc::new(rows)])?;
            Ok::<_, anyhow::Error>(SessionContext::new().read_table(Arc::new(table))?)
        };
        let changed = only_changed.then(failing).transpose()?;
        if self.write(what, failing()?, changed).await.is_ok() {
            bail!("writing {what} gave no error");
        }
        self.holds(what, old).await
    }

    async fn write(
        &self,
        what: &str,
        all: DataFrame,
        changed: Option<DataFrame>,
    ) -> Result<(u64, bool)> {
        self.write_with(what, (all, changed), None).await
    }

    async fn write_with(
        &self,
        what: &str,
        (all, changed): (DataFrame, Option<DataFrame>),
        deleted: Option<DataFrame>,
    ) -> Result<(u64, bool)> {
        let key = ["id".to_string()];
        let mut rows = Rows::new(self.project, "checked", all);
        rows.unique_key = &key;
        rows.version = Some(what);
        rows.changed = changed;
        rows.deleted = deleted;
        let written = self.destination.write(rows).await;
        let written = written.with_context(|| format!("writing {what}"))?;
        Ok((written.rows, written.replaced))
    }

    async fn holds(&self, what: &str, rows: &[Row]) -> Result<()> {
        let read = (self.read)().await;
        let read = read.with_context(|| format!("reading the table after writing {what}"))?;
        let mut got = Vec::new();
        for batch in read {
            let df = SessionContext::new().read_batch(batch)?;
            got.extend(texts(df.select_columns(&COLUMNS)?).await?);
        }
        got.sort();
        let wanted = texts(frame(rows)?).await?;
        ensure!(
            got == wanted,
            "after writing {what} the table has {got:?}, not {wanted:?}"
        );
        Ok(())
    }
}

fn batch(rows: &[Row]) -> Result<RecordBatch> {
    let names = rows.iter().map(|row| row.2);
    let columns: [ArrayRef; 4] = [
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
        Arc::new(rows.iter().map(|row| row.1).collect::<Int64Array>()),
        Arc::new(names.clone().collect::<StringArray>()),
        Arc::new(names.collect::<StringArray>()),
    ];
    let columns = COLUMNS.into_iter().zip(columns);
    // Every column can have NULLs, as those of an output can.
    let columns = columns.map(|(name, column)| (name, column, true));
    Ok(RecordBatch::try_from_iter_with_nullable(columns)?)
}

fn frame(rows: &[Row]) -> Result<DataFrame> {
    let batch = batch(rows)?;
    let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
    Ok(SessionContext::new().read_table(Arc::new(table) as Arc<dyn TableProvider>)?)
}

/// One batch, and then an error.
#[derive(Debug)]
struct Failing(RecordBatch);

impl PartitionStream for Failing {
    fn schema(&self) -> &SchemaRef {
        self.0.schema_ref()
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let error = DataFusionError::Execution("the rows end here, for a test".to_string());
        let batches = futures::stream::iter([Ok(self.0.clone()), Err(error)]);
        Box::pin(RecordBatchStreamAdapter::new(self.0.schema(), batches))
    }
}
