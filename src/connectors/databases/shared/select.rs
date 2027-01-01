//! A table read with a `SELECT` that pqflow writes: the statement, its literals and the strict
//! casts. The `SELECT` is pqflow's own, because the one of
//! `datafusion-table-providers` reads a Postgres timestamp outside the nanosecond range
//! (`9999-12-31`) as 1970, refuses whole tables over one column type and compares
//! pushed-down text by the database's rules.

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::Expr;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::Arc;

use super::scan;
pub(crate) use super::scan::LibraryError;
pub(crate) use super::scan::{failure, label};
use super::waits::Waits;
use crate::util::filters::Filters;

/// The rows of a query.
pub(crate) type Rows<'a> = Pin<
    Box<
        dyn Future<Output = std::result::Result<SendableRecordBatchStream, LibraryError>>
            + Send
            + 'a,
    >,
>;

/// Connections to one server.
pub(crate) trait Pool: Send + Sync {
    fn query<'a>(&'a self, sql: &'a str) -> Rows<'a>;

    /// A connection stopped answering. One that is kept for the next query must not be used.
    fn forget(&self) {}
}

/// Runs what a client library can only do while its thread waits.
#[cfg(any(
    feature = "odbc",
    feature = "adbc",
    feature = "oracle",
    feature = "duckdb"
))]
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::result::Result<T, LibraryError> + Send + 'static,
) -> std::result::Result<T, LibraryError> {
    tokio::task::spawn_blocking(work).await?
}

/// How a column is read.
pub(crate) struct Column {
    pub(crate) name: String,
    /// The type pqflow gives the column.
    pub(crate) data_type: DataType,
    /// The SQL that selects it, in a form the library decodes without loss.
    pub(crate) select: String,
    /// What a filter compares, when the database compares it as DataFusion does.
    pub(crate) filter: Option<Comparable>,
}

/// What a database does beyond the comparisons of its columns, and how long it may take.
pub(crate) struct Abilities {
    pub(crate) limit: Limit,
    /// It gets the keys of a join, so that it returns only the rows that can match.
    pub(crate) join_keys: bool,
    pub(crate) waits: Waits,
}

/// Who stops after the rows of a `LIMIT`.
pub(crate) enum Limit {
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
    #[cfg_attr(not(any(feature = "odbc", feature = "adbc")), allow(dead_code))]
    Here,
}

impl Limit {
    /// The most items one `IN` may have.
    fn list_items(&self) -> usize {
        match self {
            // Oracle's limit before version 23.
            Limit::Rownum => 1000,
            Limit::There | Limit::Here => usize::MAX,
        }
    }
}

pub(crate) struct Comparable {
    pub(crate) sql: String,
    /// Text: only `=` and `IN` are pushed, since a collation orders text and may
    /// call different texts equal. Extra rows are filtered out again here.
    pub(crate) text: bool,
    /// How far a timestamp may be, in microseconds, from the one that is read, when the
    /// database holds more digits. Its filters let that much more through.
    pub(crate) slack: i64,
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
    abilities: Abilities,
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

/// A table whose columns are known. The arguments are the fields of `Table`.
pub(crate) fn provider(
    pool: Box<dyn Pool>,
    clean: Box<Clean>,
    literal: Box<Literal>,
    abilities: Abilities,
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
    scan::provider(Table {
        pool,
        clean,
        literal,
        abilities,
        label,
        from,
        columns,
        schema,
    })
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
        let room = scan::MAX_STATEMENT.saturating_sub(sql.len());
        let conditions = self.conditions(filters, room);
        if !conditions.is_empty() {
            sql.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
        }
        // A limit below a filter would cut rows the filter has not seen yet.
        if let (Some(limit), true) = (limit, filters.is_empty()) {
            match self.abilities.limit {
                Limit::There => sql.push_str(&format!(" LIMIT {limit}")),
                Limit::Rownum => sql.push_str(&format!(" WHERE ROWNUM <= {limit}")),
                Limit::Here => {}
            }
        }
        sql
    }

    /// The column, if the database may compare it.
    fn comparable(&self, column: &str) -> Option<(&Comparable, &DataType)> {
        let column = self.columns.iter().find(|c| c.name == column)?;
        Some((column.filter.as_ref()?, &column.data_type))
    }

    fn literal(&self, value: &ScalarValue, column: &DataType) -> Option<String> {
        (self.literal)(value, literal(value, column)?)
    }
}

impl Filters for Table {
    type Condition = String;

    fn length(condition: &String) -> usize {
        condition.len() + " AND ".len()
    }

    fn one_of(&self, column: &str, values: &[&ScalarValue]) -> Option<String> {
        let (filter, data_type) = self.comparable(column)?;
        if filter.slack != 0 {
            // Each is a range.
            let any = values
                .iter()
                .map(|value| self.comparison(column, Operator::Eq, value))
                .collect::<Option<Vec<_>>>()?;
            return Some(self.joined(Operator::Or, any));
        }
        let literals = values
            .iter()
            .map(|value| self.literal(value, data_type))
            .collect::<Option<Vec<_>>>()?;
        let mut lists: Vec<String> = literals
            .chunks(self.abilities.limit.list_items())
            .map(|items| format!("{} IN ({})", filter.sql, items.join(", ")))
            .collect();
        match lists.len() {
            1 => lists.pop(),
            _ => Some(self.joined(Operator::Or, lists)),
        }
    }

    fn joined(&self, op: Operator, conditions: Vec<String>) -> String {
        format!("({})", conditions.join(&format!(" {op} ")))
    }

    fn comparison(&self, column: &str, op: Operator, value: &ScalarValue) -> Option<String> {
        let (filter, data_type) = self.comparable(column)?;
        let ordered = matches!(
            op,
            Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        );
        if op != Operator::Eq && (filter.text || !ordered) {
            return None;
        }
        let compare = |op: Operator, value: &ScalarValue| {
            let literal = self.literal(value, data_type)?;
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

impl scan::Source for Table {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn filters(&self, filter: &Expr) -> bool {
        self.condition(filter).is_some()
    }

    fn join_keys(&self) -> bool {
        self.abilities.join_keys
    }

    fn scan(
        self: Arc<Self>,
        schema: SchemaRef,
        projection: &[usize],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Arc<dyn PartitionStream> {
        Arc::new(Scan {
            sql: self.select(projection, filters, limit),
            schema,
            table: self,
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
            let unread = |e: String| scan::reading_failure(&table.label, &e, &table.clean);
            let waits = table.abilities.waits;
            let silent = |e: LibraryError| {
                table.pool.forget();
                unread(e.to_string())
            };
            let mut rows = waits
                .for_rows(table.pool.query(&sql))
                .await
                .map_err(silent)?
                .map_err(|e| unread(e.to_string()))?;
            // Only the wait for the database counts, and not that for who takes the rows.
            while let Some(batch) = waits
                .for_rows(poll_fn(|cx| rows.as_mut().poll_next(cx)))
                .await
                .map_err(silent)?
            {
                let batch = batch.map_err(|e| unread(e.to_string()))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    struct NoServer;

    impl Pool for NoServer {
        fn query<'a>(&'a self, _sql: &'a str) -> Rows<'a> {
            Box::pin(async { Err("no server".into()) })
        }
    }

    /// The statement for `filter` on a table with a column of each kind.
    fn sql(limit: Limit, filter: Expr) -> String {
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let columns: Vec<Column> = [
            ("k", DataType::Int64, 0),
            ("name", DataType::Utf8, 0),
            ("at", timestamp.clone(), 0),
            ("about", timestamp, 1),
        ]
        .into_iter()
        .map(|(name, data_type, slack)| Column {
            name: name.into(),
            select: name.into(),
            filter: Some(Comparable {
                sql: name.into(),
                text: data_type == DataType::Utf8,
                slack,
            }),
            data_type,
        })
        .collect();
        let fields = columns
            .iter()
            .map(|c| Field::new(&c.name, c.data_type.clone(), true));
        let table = Table {
            schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
            pool: Box::new(NoServer),
            clean: Box::new(str::to_string),
            literal: Box::new(|_, standard| (standard != "'odd'").then_some(standard)),
            abilities: Abilities {
                limit,
                join_keys: false,
                waits: Waits::default(),
            },
            label: "t".into(),
            from: "t".into(),
            columns,
        };
        table.select(&[0], &[filter], None)
    }

    fn keys(count: i64) -> Vec<Expr> {
        (0..count).map(lit).collect()
    }

    fn at(micros: i64) -> Expr {
        lit(ScalarValue::TimestampMicrosecond(Some(micros), None))
    }

    #[test]
    fn a_list_is_one_in() {
        for (filter, expected) in [
            (col("k").in_list(keys(3), false), "k IN (0, 1, 2)"),
            (col("k").in_list(keys(1), false), "k IN (0)"),
            (
                col("name").in_list(vec![lit("a"), lit("b")], false),
                "name IN ('a', 'b')",
            ),
            (
                col("at").in_list(vec![at(0), at(1)], false),
                "at IN (TIMESTAMP '1970-01-01 00:00:00', TIMESTAMP '1970-01-01 00:00:00.000001')",
            ),
        ] {
            let sql = sql(Limit::There, filter);
            assert_eq!(sql, format!("SELECT k FROM t WHERE {expected}"));
        }
    }

    #[test]
    fn a_list_of_inexact_times_is_a_range_for_each() {
        let sql = sql(
            Limit::There,
            col("about").in_list(vec![at(1), at(5)], false),
        );
        let time = |micros: i64| format!("TIMESTAMP '1970-01-01 00:00:00.00000{micros}'");
        let expected = format!(
            "SELECT k FROM t WHERE ((about >= TIMESTAMP '1970-01-01 00:00:00' AND about <= {}) \
             OR (about >= {} AND about <= {}))",
            time(2),
            time(4),
            time(6)
        );
        assert_eq!(sql, expected);
    }

    #[test]
    fn a_list_with_an_item_the_database_may_misread_stays_here() {
        for item in ["it's", "odd"] {
            let filter = col("name").in_list(vec![lit("a"), lit(item)], false);
            assert_eq!(sql(Limit::There, filter), "SELECT k FROM t", "{item}");
        }
        let null = vec![lit(1i64), lit(ScalarValue::Int64(None))];
        for filter in [
            col("k").in_list(null, false),
            col("k").in_list(keys(2), true),
            col("k").in_list(vec![lit(1i64), col("k")], false),
        ] {
            assert_eq!(sql(Limit::There, filter), "SELECT k FROM t");
        }
    }

    #[test]
    fn oracle_gets_at_most_a_thousand_items_in_a_list() {
        let list = |count| sql(Limit::Rownum, col("k").in_list(keys(count), false));
        assert_eq!(list(1000).matches(" IN (").count(), 1);
        let sql = list(2001);
        let lists: Vec<&str> = sql.split(" OR ").collect();
        assert_eq!(lists.len(), 3, "{sql}");
        assert!(lists[0].starts_with("SELECT k FROM t WHERE (k IN (0, 1, "));
        assert!(lists[1].starts_with("k IN (1000, ") && lists[1].ends_with(", 1999)"));
        assert_eq!(lists[2], "k IN (2000))");
    }

    #[test]
    fn a_filter_too_long_for_a_statement_stays_here() {
        let long = || col("k").in_list(keys(100_000), false);
        assert_eq!(sql(Limit::There, long()), "SELECT k FROM t");
        let fits = sql(Limit::There, col("k").in_list(keys(30_000), false));
        assert!(fits.ends_with(", 29999)") && fits.len() < 250_000);
    }
}
