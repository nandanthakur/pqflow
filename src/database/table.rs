//! A table read with a `SELECT` that pqflow writes: the statement, the filters that are safe
//! to push down and the strict casts. The `SELECT` is pqflow's own, because the one of
//! `datafusion-table-providers` reads a Postgres timestamp outside the nanosecond range
//! (`9999-12-31`) as 1970, refuses whole tables over one column type and compares
//! pushed-down text by the database's rules.

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{BinaryExpr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::Arc;

pub(crate) type LibraryError = Box<dyn std::error::Error + Send + Sync>;

/// The rows of a query.
pub(super) type Rows<'a> = Pin<
    Box<
        dyn Future<Output = std::result::Result<SendableRecordBatchStream, LibraryError>>
            + Send
            + 'a,
    >,
>;

/// Connections to one server.
pub(super) trait Pool: Send + Sync {
    fn query<'a>(&'a self, sql: &'a str) -> Rows<'a>;
}

/// Runs what a client library can only do while its thread waits.
#[cfg(any(feature = "odbc", feature = "oracle"))]
pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::result::Result<T, LibraryError> + Send + 'static,
) -> std::result::Result<T, LibraryError> {
    tokio::task::spawn_blocking(work).await?
}

/// How a column is read.
pub(super) struct Column {
    pub(super) name: String,
    /// The type pqflow gives the column.
    pub(super) data_type: DataType,
    /// The SQL that selects it, in a form the library decodes without loss.
    pub(super) select: String,
    /// What a filter compares, when the database compares it as DataFusion does.
    pub(super) filter: Option<Comparable>,
}

/// Who stops after the rows of a `LIMIT`.
pub(super) enum Limit {
    /// The database, which takes `LIMIT n`.
    #[cfg_attr(
        not(any(feature = "database-server", feature = "flight_sql")),
        allow(dead_code)
    )]
    There,
    /// The database, which counts rows with Oracle's `ROWNUM`.
    #[cfg_attr(not(feature = "oracle"), allow(dead_code))]
    Rownum,
    /// DataFusion, for a database that may do neither.
    #[cfg_attr(not(feature = "odbc"), allow(dead_code))]
    Here,
}

pub(super) struct Comparable {
    pub(super) sql: String,
    /// Text: only `=` and `IN` are pushed, since a collation orders text and may
    /// call different texts equal. Extra rows are filtered out again here.
    pub(super) text: bool,
    /// How far a timestamp may be, in microseconds, from the one that is read, when the
    /// database holds more digits. Its filters let that much more through.
    pub(super) slack: i64,
}

type Clean = dyn Fn(&str) -> String + Send + Sync;
type Literal = dyn Fn(&ScalarValue, String) -> Option<String> + Send + Sync;

/// One table of a server, registered as a source.
struct Table {
    pool: Box<dyn Pool>,
    /// An error's text with nothing of the connection in it.
    clean: Box<Clean>,
    /// The literal a filter compares with, given as standard SQL; `None` keeps the filter
    /// here.
    literal: Box<Literal>,
    limit: Limit,
    /// `source 'orders' (postgres table 'public.orders')`, for errors.
    label: String,
    /// The table's quoted name.
    from: String,
    columns: Vec<Column>,
    schema: SchemaRef,
}

impl std::fmt::Debug for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.label)
    }
}

/// What errors call a source.
pub(super) fn label(name: &str, kind: &str, table: &str) -> String {
    format!("source '{name}' ({kind} table '{table}')")
}

/// A table whose columns are known. The arguments are the fields of `Table`.
pub(super) fn provider(
    pool: Box<dyn Pool>,
    clean: Box<Clean>,
    literal: Box<Literal>,
    limit: Limit,
    label: String,
    from: String,
    columns: Vec<Column>,
) -> Arc<dyn TableProvider> {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| Field::new(&c.name, c.data_type.clone(), true))
            .collect::<Vec<_>>(),
    ));
    Arc::new(ServerTable(Arc::new(Table {
        pool,
        clean,
        literal,
        limit,
        label,
        from,
        columns,
        schema,
    })))
}

/// `cleaned` is an error `Table::clean` has been through.
pub(super) fn failure(label: &str, cleaned: &str) -> DataFusionError {
    DataFusionError::Execution(format!("{label}: {cleaned}"))
}

impl Table {
    fn select(&self, projection: &[usize], filters: &[Expr], limit: Option<usize>) -> String {
        let columns: Vec<&str> = projection
            .iter()
            .map(|&i| self.columns[i].select.as_str())
            .collect();
        // `count(*)` needs the rows but no column.
        let columns = if columns.is_empty() {
            "1".to_string()
        } else {
            columns.join(", ")
        };
        let mut sql = format!("SELECT {columns} FROM {}", self.from);
        let conditions: Vec<String> = filters.iter().filter_map(|f| self.condition(f)).collect();
        if !conditions.is_empty() {
            sql.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
        }
        // A limit below a filter would cut rows the filter has not seen yet.
        if let (Some(limit), true) = (limit, filters.is_empty()) {
            match self.limit {
                Limit::There => sql.push_str(&format!(" LIMIT {limit}")),
                Limit::Rownum => sql.push_str(&format!(" WHERE ROWNUM <= {limit}")),
                Limit::Here => {}
            }
        }
        sql
    }

    /// `filter` as SQL that is true for at least every row DataFusion would keep;
    /// `None` when that is not certain. There is no `NOT`, which would turn extra
    /// rows into missing ones.
    fn condition(&self, filter: &Expr) -> Option<String> {
        match filter {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => Some(format!(
                    "({} {op} {})",
                    self.condition(left)?,
                    self.condition(right)?
                )),
                _ => match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(value, _)) => {
                        self.comparison(&c.name, *op, value)
                    }
                    (Expr::Literal(value, _), Expr::Column(c)) => {
                        self.comparison(&c.name, op.swap()?, value)
                    }
                    _ => None,
                },
            },
            Expr::Between(between) if !between.negated => {
                let Expr::Column(c) = between.expr.as_ref() else {
                    return None;
                };
                let (Expr::Literal(low, _), Expr::Literal(high, _)) =
                    (between.low.as_ref(), between.high.as_ref())
                else {
                    return None;
                };
                Some(format!(
                    "({} AND {})",
                    self.comparison(&c.name, Operator::GtEq, low)?,
                    self.comparison(&c.name, Operator::LtEq, high)?
                ))
            }
            Expr::InList(list) if !list.negated && !list.list.is_empty() => {
                let Expr::Column(c) = list.expr.as_ref() else {
                    return None;
                };
                let any = list
                    .list
                    .iter()
                    .map(|item| match item {
                        Expr::Literal(value, _) => self.comparison(&c.name, Operator::Eq, value),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(format!("({})", any.join(" OR ")))
            }
            _ => None,
        }
    }

    fn comparison(&self, column: &str, op: Operator, value: &ScalarValue) -> Option<String> {
        let column = self.columns.iter().find(|c| c.name == column)?;
        let filter = column.filter.as_ref()?;
        let ordered = matches!(
            op,
            Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        );
        if op != Operator::Eq && (filter.text || !ordered) {
            return None;
        }
        let compare = |op: Operator, value: &ScalarValue| {
            let literal = (self.literal)(value, literal(value, &column.data_type)?)?;
            Some(format!("{} {op} {literal}", filter.sql))
        };
        if filter.slack == 0 {
            return compare(op, value);
        }
        let from = || compare(Operator::GtEq, &moved(value, -filter.slack)?);
        let to = || compare(Operator::LtEq, &moved(value, filter.slack)?);
        match op {
            Operator::Eq => Some(format!("({} AND {})", from()?, to()?)),
            Operator::Gt | Operator::GtEq => from(),
            Operator::Lt | Operator::LtEq => to(),
            _ => None,
        }
    }
}

/// A timestamp moved by some microseconds.
fn moved(value: &ScalarValue, by: i64) -> Option<ScalarValue> {
    let unit = DataType::Timestamp(TimeUnit::Microsecond, None);
    match value.cast_to(&unit).ok()? {
        ScalarValue::TimestampMicrosecond(Some(at), None) => Some(
            ScalarValue::TimestampMicrosecond(Some(at.checked_add(by)?), None),
        ),
        _ => None,
    }
}

/// A literal every server reads as DataFusion does, if it is of the column's kind.
fn literal(value: &ScalarValue, column: &DataType) -> Option<String> {
    if value.is_null() {
        return None;
    }
    let text = || array_value_to_string(&value.to_array().ok()?, 0).ok();
    match (value.data_type(), column) {
        (value, column) if value.is_integer() && column.is_integer() => text(),
        (DataType::Boolean, DataType::Boolean) => text(),
        (DataType::Date32, DataType::Date32) => plain_date(text()?).map(|d| format!("DATE '{d}'")),
        (DataType::Timestamp(unit, None), DataType::Timestamp(_, None)) => {
            // Not every server has nanoseconds.
            if unit == TimeUnit::Nanosecond {
                return None;
            }
            let text = text()?;
            let (date, time) = text.split_once('T')?;
            Some(format!("TIMESTAMP '{} {time}'", plain_date(date.into())?))
        }
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8) => {
            let text = value.try_as_str()??;
            // Quotes and backslashes are read differently by server settings, and
            // the library drops double quotes from MySQL statements.
            let safe = !text.contains(['\'', '"', '\\', '\0']);
            safe.then(|| format!("'{text}'"))
        }
        _ => None,
    }
}

/// A date with a four-digit year, which every server reads the same way.
fn plain_date(text: String) -> Option<String> {
    let digits = |b: u8| b.is_ascii_digit() || b == b'-';
    (text.len() == 10 && !text.starts_with(['0', '-']) && text.bytes().all(digits)).then_some(text)
}

#[derive(Debug)]
struct ServerTable(Arc<Table>);

impl TableProvider for ServerTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| match self.0.condition(filter) {
                // DataFusion checks the rows again.
                Some(_) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn scan<'a, 'b, 'c, 'd, 'async_trait>(
        &'a self,
        _state: &'b dyn Session,
        projection: Option<&'c [usize]>,
        filters: &'d [Expr],
        limit: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        'c: 'async_trait,
        'd: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let all: Vec<usize>;
            let projection = match projection {
                Some(projection) => projection,
                None => {
                    all = (0..self.0.columns.len()).collect();
                    &all
                }
            };
            let schema = Arc::new(self.0.schema.project(projection)?);
            let scan = Arc::new(Scan {
                sql: self.0.select(projection, filters, limit),
                schema: Arc::clone(&schema),
                table: Arc::clone(&self.0),
            });
            Ok(Arc::new(StreamingTableExec::try_new(
                schema,
                vec![scan as Arc<dyn PartitionStream>],
                None,
                [],
                false,
                None,
            )?) as Arc<dyn ExecutionPlan>)
        })
    }
}

#[derive(Debug)]
struct Scan {
    table: Arc<Table>,
    sql: String,
    schema: SchemaRef,
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 2);
        let tx = builder.tx();
        let table = Arc::clone(&self.table);
        let (sql, schema) = (self.sql.clone(), Arc::clone(&self.schema));
        builder.spawn(async move {
            let fail = |e: String| failure(&table.label, &(table.clean)(&e));
            let mut rows = table
                .pool
                .query(&sql)
                .await
                .map_err(|e| fail(e.to_string()))?;
            while let Some(batch) = poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
                let batch = batch.map_err(|e| fail(e.to_string()))?;
                let batch = typed(&batch, &schema).map_err(|e| fail(e.to_string()))?;
                if tx.send(Ok(batch)).await.is_err() {
                    // The query was dropped, or has all the rows it needs.
                    break;
                }
            }
            Ok(())
        });
        builder.build()
    }
}

/// Casts the decoded columns to the table's types. A value that does not fit is
/// an error, never a NULL.
fn typed(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    // Some libraries know no columns when there is no row.
    if batch.num_rows() == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            cast_with_options(column, field.data_type(), &strict)
                .map_err(|e| DataFusionError::Execution(format!("column '{}': {e}", field.name())))
        })
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}
