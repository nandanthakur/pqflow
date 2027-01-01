//! What every table read by pqflow's own statement shares, whatever language the statement is
//! in: the table DataFusion sees, and which filters are safe to push down.

use super::join_keys::JoinKeyScan;
use super::waits::TIMED_OUT;
use crate::util::errors::ConnectionLost;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The longest statement a filter may make, in bytes. ClickHouse takes 256 KiB unless it is
/// set up otherwise; the other servers take more.
pub(crate) const MAX_STATEMENT: usize = 250_000;

pub(crate) type LibraryError = Box<dyn std::error::Error + Send + Sync>;

/// What errors call a source.
pub(crate) fn label(name: &str, kind: &str, table: &str) -> String {
    format!("source '{name}' ({kind} table '{table}')")
}

/// `cleaned` is an error with nothing of the connection in it.
pub(crate) fn failure(label: &str, cleaned: &str) -> DataFusionError {
    DataFusionError::Execution(format!("{label}: {cleaned}"))
}

/// What the client libraries say when a server hung up or is gone. Most of them keep only the
/// text of an error that comes after the first rows, so there is no type to look for.
/// The tests cut a connection to each of these servers (`tests/common/cut.rs`), and so find a
/// text that an upgrade of a library changed.
const LOST: &[&str] = &[
    // pqflow's own, when a wait ran out.
    TIMED_OUT,
    // Postgres, and MySQL while it connects.
    "connection closed",
    "error communicating with the server",
    "error connecting to server",
    "terminating connection due to administrator command",
    "the database system is",
    // MySQL.
    "Input/output error",
    // ClickHouse: pqflow's own words for any failure of the request.
    "Cannot connect to the server",
    // SQL Server.
    "during the attempt of performing I/O",
    // Oracle: the connection ended, or nobody listens.
    "DPI-1080",
    "ORA-03113",
    "ORA-03135",
    "ORA-12541",
    // MongoDB: the client's words, and pqflow's own when it finds no server.
    "I/O error",
    "could not connect to the server",
    // What the MongoDB driver makes of an answer that ends too early.
    "document length incorrect",
];

/// The error of a query for rows. `raw` is the library's text, before `clean` hides the login.
pub(crate) fn reading_failure(
    label: &str,
    raw: &str,
    clean: impl Fn(&str) -> String,
) -> DataFusionError {
    let cleaned = clean(raw);
    if !LOST.iter().any(|text| raw.contains(text)) {
        return failure(label, &cleaned);
    }
    DataFusionError::External(Box::new(ConnectionLost(format!("{label}: {cleaned}"))))
}

/// One table of a database.
pub(crate) trait Source: std::fmt::Debug + Send + Sync + 'static {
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

pub(crate) fn provider(source: impl Source) -> Arc<dyn TableProvider> {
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
