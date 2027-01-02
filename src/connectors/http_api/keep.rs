//! `keep = true` of `each`: asks an API only for the values that a model doesn't have yet.
//!
//! The values of the other source are read when the source is opened, and the API is asked by the
//! first scan, as only a scan has the filter that says which values the model has
//! (`project::kept_values`). Without that filter all values are asked for. With `changed`, a model
//! has a value only if it has it with what that column says now.

use crate::connectors::http_api::each::Values;
use crate::connectors::http_api::{pages, Api};
use crate::project::kept_values::leaves_out;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{anyhow, Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::Mutex;

pub(super) struct KeepTable {
    source: String,
    api: Arc<Api>,
    values: Values,
    schema: SchemaRef,
    /// Held while the server is asked, so that a scan that needs the same rows waits for them.
    read: Mutex<Vec<Read>>,
}

/// The rows of `values`. A failure is kept as its message, so that the next scan gets it without
/// asking again.
struct Read {
    values: Vec<Vec<ScalarValue>>,
    table: Result<Arc<dyn TableProvider>, String>,
}

impl KeepTable {
    /// `schema` has the columns of `each` too.
    pub(super) fn new(source: &str, api: Arc<Api>, values: Values, schema: SchemaRef) -> Self {
        Self {
            source: source.to_string(),
            api,
            values,
            schema,
            read: Mutex::default(),
        }
    }

    fn columns(&self) -> Vec<&str> {
        let fields = self.values.fields.iter();
        fields.map(|field| field.name().as_str()).collect()
    }

    async fn rows(&self, filters: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        let columns = self.columns();
        let left_out: Vec<_> = filters
            .iter()
            .filter_map(|filter| leaves_out(filter, &columns))
            .collect();
        let is_needed = |values: &&Vec<ScalarValue>| !left_out.iter().any(|is_out| is_out(values));
        let needed: Vec<Vec<ScalarValue>> =
            self.values.all.iter().filter(is_needed).cloned().collect();
        let mut read = self.read.lock().await;
        // Both are in the order of the column.
        if let Some(found) = read.iter().find(|read| read.values == needed) {
            return found.table.clone().map_err(|message| anyhow!(message));
        }
        let values = Values {
            fields: self.values.fields.clone(),
            all: needed.clone(),
        };
        let table = pages::read_each(&self.api, values).await;
        let table = table.map_err(|e| format!("{e:#}"));
        read.push(Read {
            values: needed,
            table: table.clone(),
        });
        table.map_err(|message| anyhow!(message))
    }
}

impl std::fmt::Debug for KeepTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Nothing of the API, as each setting can be a secret.
        f.debug_struct("KeepTable")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl TableProvider for KeepTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let columns = self.columns();
        let supported = |filter: &&Expr| match leaves_out(filter, &columns) {
            // DataFusion checks the rows again.
            Some(_) => TableProviderFilterPushDown::Inexact,
            None => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(supported).collect())
    }

    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn scan<'a, 'b, 'c, 'd, 'async_trait>(
        &'a self,
        state: &'b dyn Session,
        projection: Option<&'c [usize]>,
        filters: &'d [Expr],
        limit: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = DataFusionResult<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        'c: 'async_trait,
        'd: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let rows = self.rows(filters).await;
            // In this order, as a box hides the type, and so the kind, of its outermost error.
            let rows = rows
                .of_kind(ErrorKind::SourceUnavailable)
                .with_context(|| format!("reading source '{}'", self.source))
                .map_err(|e| DataFusionError::External(e.into()))?;
            rows.scan(state, projection, &[], limit).await
        })
    }
}
