//! What every table read by pqflow's own statement shares, whatever language the statement is
//! in: the table DataFusion sees, and which filters are safe to push down.

use super::join_keys::JoinKeyScan;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{BinaryExpr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The longest statement a filter may make, in bytes. ClickHouse takes 256 KiB unless it is
/// set up otherwise; the other servers take more.
pub(super) const MAX_STATEMENT: usize = 250_000;

pub(crate) type LibraryError = Box<dyn std::error::Error + Send + Sync>;

/// What errors call a source.
pub(super) fn label(name: &str, kind: &str, table: &str) -> String {
    format!("source '{name}' ({kind} table '{table}')")
}

/// `cleaned` is an error with nothing of the connection in it.
pub(super) fn failure(label: &str, cleaned: &str) -> DataFusionError {
    DataFusionError::Execution(format!("{label}: {cleaned}"))
}

/// One table of a database.
pub(super) trait Source: std::fmt::Debug + Send + Sync + 'static {
    fn schema(&self) -> &SchemaRef;

    /// Whether the database can run `filter`.
    fn filters(&self, filter: &Expr) -> bool;

    /// Whether the database gets the keys of a join, as filters that `scan` leaves out when the
    /// database can't run them.
    fn join_keys(&self) -> bool {
        false
    }

    /// The statement for the columns in `projection`, whose types are `schema`. The filters
    /// are ones `filters` said yes to; a limit below them would cut rows that they have not
    /// seen yet.
    fn scan(
        self: Arc<Self>,
        schema: SchemaRef,
        projection: &[usize],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Arc<dyn PartitionStream>;
}

/// Filters in the database's language.
pub(super) trait Filters {
    type Condition;

    /// `column op value`, true for at least every row DataFusion would keep; `None` when that
    /// is not certain. The operators are the six comparisons and any other a filter may hold.
    fn comparison(
        &self,
        column: &str,
        op: Operator,
        value: &ScalarValue,
    ) -> Option<Self::Condition>;

    /// `column` equals one of `values`, of which there is at least one; `None` when `comparison`
    /// gives none for any of them. Most servers look a value up in a list, but try the
    /// conditions of an `OR` one by one for every row.
    fn one_of(&self, column: &str, values: &[&ScalarValue]) -> Option<Self::Condition>;

    /// How long a condition is in a statement, in bytes.
    fn length(condition: &Self::Condition) -> usize;

    /// Joins conditions, never none, with `AND` or `OR`.
    fn joined(&self, op: Operator, conditions: Vec<Self::Condition>) -> Self::Condition;

    /// `filter` as a condition that is true for at least every row DataFusion would keep;
    /// `None` when that is not certain. There is no `NOT`, which would turn extra
    /// rows into missing ones.
    fn condition(&self, filter: &Expr) -> Option<Self::Condition> {
        match filter {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => {
                    let both = vec![self.condition(left)?, self.condition(right)?];
                    Some(self.joined(*op, both))
                }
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
                let both = vec![
                    self.comparison(&c.name, Operator::GtEq, low)?,
                    self.comparison(&c.name, Operator::LtEq, high)?,
                ];
                Some(self.joined(Operator::And, both))
            }
            Expr::InList(list) if !list.negated && !list.list.is_empty() => {
                let Expr::Column(c) = list.expr.as_ref() else {
                    return None;
                };
                let values = list
                    .list
                    .iter()
                    .map(|item| match item {
                        Expr::Literal(value, _) => Some(value),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                self.one_of(&c.name, &values)
            }
            _ => None,
        }
    }

    /// The conditions of a statement that has `room` bytes left. One that doesn't fit is left
    /// out, which is safe because DataFusion checks the rows again.
    fn conditions(&self, filters: &[Expr], mut room: usize) -> Vec<Self::Condition> {
        let conditions = filters.iter().filter_map(|filter| self.condition(filter));
        conditions
            .filter(
                |condition| match room.checked_sub(Self::length(condition)) {
                    Some(left) => {
                        room = left;
                        true
                    }
                    None => false,
                },
            )
            .collect()
    }
}

pub(super) fn provider(source: impl Source) -> Arc<dyn TableProvider> {
    Arc::new(SourceTable(Arc::new(source)))
}

#[derive(Debug)]
struct SourceTable(Arc<dyn Source>);

impl TableProvider for SourceTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.0.schema())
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
            .map(|filter| match self.0.filters(filter) {
                // DataFusion checks the rows again.
                true => TableProviderFilterPushDown::Inexact,
                false => TableProviderFilterPushDown::Unsupported,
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
                    all = (0..self.0.schema().fields().len()).collect();
                    &all
                }
            };
            let schema = Arc::new(self.0.schema().project(projection)?);
            let source = Arc::clone(&self.0);
            if source.join_keys() && limit.is_none() {
                let (projection, filters) = (projection.to_vec(), filters.to_vec());
                let scan = JoinKeyScan::new(source, schema, projection, filters);
                return Ok(Arc::new(scan) as Arc<dyn ExecutionPlan>);
            }
            let scan = source.scan(Arc::clone(&schema), projection, filters, limit);
            Ok(Arc::new(StreamingTableExec::try_new(
                schema,
                vec![scan],
                None,
                [],
                false,
                None,
            )?) as Arc<dyn ExecutionPlan>)
        })
    }
}
