//! What the databases that take pqflow's own SQL share, DuckDB's file among them: the
//! `SELECT`, the filters that are safe to push down and the strict casts.
//! `datafusion-table-providers` connects and streams rows for most; the `SELECT` is pqflow's
//! own, because the library's reads a Postgres
//! timestamp outside the nanosecond range (`9999-12-31`) as 1970, refuses whole
//! tables over one column type and compares pushed-down text by the database's rules.

use super::Connection;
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

/// What each server does its own way. It holds its connection. The names it is given
/// were checked to be identifiers.
pub(super) trait Server: Send + Sync + Sized + 'static {
    fn connect(
        &mut self,
    ) -> impl Future<Output = std::result::Result<Box<dyn Pool>, LibraryError>> + Send;

    /// An error's text with nothing of the connection in it.
    fn clean(&self, error: &str) -> String;

    /// The table's quoted name.
    fn quoted(&self, schema: Option<&str>, table: &str) -> String;

    /// A query for the name and the declared type of every column, in order.
    fn columns_sql(&self, schema: Option<&str>, table: &str) -> String;

    /// `None` for a type that can't be read.
    fn column(&self, name: &str, declared: &str) -> Option<Column>;

    /// The literal a filter compares with, given as standard SQL. `None` keeps the filter
    /// here.
    fn literal(&self, _value: &ScalarValue, standard: String) -> Option<String> {
        Some(standard)
    }
}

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

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "duckdb",
    feature = "mssql"
))]
pub(super) use library::pool;

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "duckdb",
    feature = "mssql"
))]
mod library {
    use super::{Pool, Rows};
    use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;

    struct LibraryPool<T, P>(Box<dyn DbConnectionPool<T, P> + Send + Sync>);

    pub(crate) fn pool<T: 'static, P: 'static>(
        pool: impl DbConnectionPool<T, P> + Send + Sync + 'static,
    ) -> Box<dyn Pool> {
        Box::new(LibraryPool(Box::new(pool)))
    }

    impl<T: 'static, P: 'static> Pool for LibraryPool<T, P> {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            Box::pin(async move {
                let connection = self.0.connect().await?;
                if let Some(connection) = connection.as_async() {
                    return connection.query_arrow(sql, &[], None).await;
                }
                connection
                    .as_sync()
                    .ok_or("the connection can't run queries")?
                    .query_arrow(sql, &[], None)
            })
        }
    }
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

pub(super) struct Comparable {
    pub(super) sql: String,
    /// Text: only `=` and `IN` are pushed, since a collation orders text and may
    /// call different texts equal. Extra rows are filtered out again here.
    pub(super) text: bool,
    /// How far a timestamp may be, in microseconds, from the one that is read, when the
    /// database holds more digits. Its filters let that much more through.
    pub(super) slack: i64,
}

type Literal = dyn Fn(&ScalarValue, String) -> Option<String> + Send + Sync;

/// One table of a server, registered as a source.
struct Table {
    pool: Box<dyn Pool>,
    /// `Server::clean`.
    clean: Box<dyn Fn(&str) -> String + Send + Sync>,
    /// `Server::literal`.
    literal: Box<Literal>,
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

/// Opens the table for the source `name`; `kind` is its `type`.
pub(super) async fn open(
    mut server: impl Server,
    kind: &str,
    name: &str,
    table: &str,
) -> Result<Arc<dyn TableProvider>> {
    let label = format!("source '{name}' ({kind} table '{table}')");
    let (schema, table) = match table.split_once('.') {
        Some((schema, table)) => (Some(schema), table),
        None => (None, table),
    };
    let connected = server.connect().await;
    let fail = |e: LibraryError| failure(&label, &server.clean(&e.to_string()));
    let pool = connected.map_err(fail)?;
    let listed = names_and_types(pool.as_ref(), &server.columns_sql(schema, table)).await;
    let columns = listed
        .map_err(fail)?
        .into_iter()
        .map(|(column, declared)| {
            server.column(&column, &declared).ok_or_else(|| {
                fail(
                    format!("column '{column}' has the type {declared}, which can't be read")
                        .into(),
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if columns.is_empty() {
        return Err(fail("table not found, or this user may not see it".into()));
    }
    let from = server.quoted(schema, table);
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| Field::new(&c.name, c.data_type.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let server = Arc::new(server);
    let for_literals = Arc::clone(&server);
    Ok(Arc::new(ServerTable(Arc::new(Table {
        pool,
        clean: Box::new(move |error| server.clean(error)),
        literal: Box::new(move |value, standard| for_literals.literal(value, standard)),
        label,
        from,
        columns,
        schema,
    }))))
}

/// The Arrow type of `decimal(precision, scale)`; `None` for one Arrow can't hold.
pub(super) fn decimal(precision: &str, scale: &str) -> Option<DataType> {
    let (precision, scale) = (
        precision.trim().parse().ok()?,
        scale.trim().parse::<i8>().ok()?,
    );
    if scale < 0 {
        return None;
    }
    match precision {
        1..=38 => Some(DataType::Decimal128(precision, scale)),
        39..=76 => Some(DataType::Decimal256(precision, scale)),
        _ => None,
    }
}

/// `cleaned` is an error `Server::clean` has been through.
fn failure(label: &str, cleaned: &str) -> DataFusionError {
    DataFusionError::Execution(format!("{label}: {cleaned}"))
}

/// The error without the login, and with advice when it is about certificates.
#[cfg_attr(
    not(any(feature = "postgres", feature = "mysql", feature = "mssql")),
    allow(dead_code)
)]
pub(crate) fn explain(connection: &Connection, error: &str) -> String {
    let mut text = connection.clean(error);
    if ["TLS", "certificate", "SSL"]
        .iter()
        .any(|word| error.contains(word))
    {
        text.push_str(
            "\nThe server's certificate is checked unless the connection says otherwise: add \
             ?sslrootcert=/path/to/ca.pem for a private authority, or see sslmode in docs/sources.md",
        );
    }
    text
}

/// The one value of a query.
#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
pub(super) async fn text(pool: &dyn Pool, sql: &str) -> std::result::Result<String, LibraryError> {
    let stream = pool.query(sql).await?;
    let batches = datafusion::physical_plan::common::collect(stream).await?;
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or("the query returned no row")?;
    Ok(array_value_to_string(batch.column(0), 0)?)
}

/// The rows of a query with two text columns.
async fn names_and_types(
    pool: &dyn Pool,
    sql: &str,
) -> std::result::Result<Vec<(String, String)>, LibraryError> {
    let stream = pool.query(sql).await?;
    let mut rows = Vec::new();
    for batch in datafusion::physical_plan::common::collect(stream).await? {
        for row in 0..batch.num_rows() {
            rows.push((
                array_value_to_string(batch.column(0), row)?,
                array_value_to_string(batch.column(1), row)?,
            ));
        }
    }
    Ok(rows)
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
            sql.push_str(&format!(" LIMIT {limit}"));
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
