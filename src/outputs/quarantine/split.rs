//! The step of a model's query that takes the bad rows out.
//!
//! It is a step in the plan of the write itself, and tells DataFusion that it keeps the rows
//! in their order. As a query of its own that the write reads from, it would be planned
//! apart: DataFusion then sees no use for an ORDER BY and deals the sorted rows out to
//! several partitions, which the write reads in any order.

use crate::events::report::failed_checks;
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray};
use datafusion::arrow::compute::{filter_record_batch, not};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchemaRef, Result as DfResult};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::parquet::arrow::AsyncArrowWriter;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion::prelude::*;
use futures::{StreamExt, TryStreamExt};
use std::cmp::Ordering as Order;
use std::collections::BTreeMap;
use std::fmt;
use std::future::{ready, Future};
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::AsyncWrite;
use tokio::sync::Mutex;

/// The columns that a row in quarantine has besides the model's.
pub(super) const CHECKS: &str = "quarantine_checks";
pub(super) const RUN_ID: &str = "quarantine_run_id";

/// Between the names in `CHECKS`.
const SEPARATOR: &str = ", ";

/// How many rows are in quarantine, and how many of them failed each check.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Quarantined {
    pub(crate) rows: u64,
    pub(crate) checks: BTreeMap<String, u64>,
}

impl Quarantined {
    /// Count `rows` more that failed `checks`, as `CHECKS` has them.
    pub(super) fn add(&mut self, checks: &str, rows: u64) {
        self.rows += rows;
        for check in checks.split(SEPARATOR) {
            *self.checks.entry(check.to_string()).or_default() += rows;
        }
    }

    pub(super) fn and(mut self, other: Self) -> Self {
        self.rows += other.rows;
        for (check, rows) in other.checks {
            *self.checks.entry(check).or_default() += rows;
        }
        self
    }

    pub(super) fn text(&self) -> String {
        failed_checks(&self.checks)
    }
}

/// The writer keeps a row group in memory, which no memory limit counts.
const ROW_GROUP_BYTES: usize = 16 * 1024 * 1024;

/// The step's name in a printed plan.
const NAME: &str = "GoodRows";

/// A check by its name, and the condition of a row that fails it.
pub(super) type Rules = Vec<(String, Arc<dyn PhysicalExpr>)>;

pub(super) type Writer = AsyncArrowWriter<Box<dyn AsyncWrite + Unpin + Send>>;

/// The columns of a row in quarantine: those of the model, `schema`, and two more.
pub(super) fn bad_schema(schema: &Schema) -> SchemaRef {
    let own = [CHECKS, RUN_ID].map(|c| Arc::new(Field::new(c, DataType::Utf8, false)));
    let fields = schema.fields().iter().cloned().chain(own);
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

/// Where the rows of a model part.
pub(super) struct Split {
    rules: Rules,
    bad_schema: SchemaRef,
    run_id: String,
    read: AtomicU64,
    bad: Mutex<Bad>,
}

struct Bad {
    writer: Writer,
    counts: Quarantined,
}

impl Split {
    /// `writer` takes rows with the columns `bad_schema`.
    pub(super) fn new(rules: Rules, bad_schema: SchemaRef, run_id: &str, writer: Writer) -> Self {
        Self {
            rules,
            bad_schema,
            run_id: run_id.to_string(),
            read: AtomicU64::new(0),
            bad: Mutex::new(Bad {
                writer,
                counts: Quarantined::default(),
            }),
        }
    }

    /// The good rows of `batch`. The others are written.
    async fn good_rows(&self, batch: RecordBatch) -> DfResult<RecordBatch> {
        self.read
            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
        let mut flags: Vec<BooleanArray> = Vec::with_capacity(self.rules.len());
        for (_, is_bad) in &self.rules {
            let flag = is_bad.evaluate(&batch)?.into_array(batch.num_rows())?;
            flags.push(flag.as_boolean().clone());
        }
        if flags.iter().all(|f| f.true_count() == 0) {
            return Ok(batch);
        }
        let failed = |row: usize| -> Vec<&str> {
            let fails = |f: &BooleanArray| f.is_valid(row) && f.value(row);
            let mut names = Vec::new();
            for ((name, _), _) in self.rules.iter().zip(&flags).filter(|(_, f)| fails(f)) {
                // Two patterns for one column have the same name.
                if !names.contains(&name.as_str()) {
                    names.push(name.as_str());
                }
            }
            names
        };
        let failed: Vec<Vec<&str>> = (0..batch.num_rows()).map(failed).collect();
        let is_good: BooleanArray = failed.iter().map(|names| Some(names.is_empty())).collect();
        let bad = filter_record_batch(&batch, &not(&is_good)?)?;
        let checks = failed.iter().filter(|names| !names.is_empty());
        self.write(bad, checks.map(|names| names.join(SEPARATOR)).collect())
            .await?;
        Ok(filter_record_batch(&batch, &is_good)?)
    }

    async fn write(&self, rows: RecordBatch, checks: Vec<String>) -> DfResult<()> {
        let mut bad = self.bad.lock().await;
        for text in &checks {
            bad.counts.add(text, 1);
        }
        let run_ids = StringArray::from(vec![self.run_id.as_str(); checks.len()]);
        let own: [ArrayRef; 2] = [Arc::new(StringArray::from(checks)), Arc::new(run_ids)];
        let columns = rows.columns().iter().cloned().chain(own).collect();
        bad.writer
            .write(&RecordBatch::try_new(self.bad_schema.clone(), columns)?)
            .await?;
        if bad.writer.in_progress_size() > ROW_GROUP_BYTES {
            bad.writer.flush().await?;
        }
        Ok(())
    }

    fn describe(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.rules.iter().map(|(name, _)| name.as_str()).collect();
        write!(f, "{NAME}: checks=[{}]", names.join(SEPARATOR))
    }

    /// Complete the staged file. How many rows were read, and which were bad.
    pub(super) async fn finish(&self) -> Result<(u64, Quarantined)> {
        let mut bad = self.bad.lock().await;
        bad.writer.finish().await.context("staging the bad rows")?;
        Ok((
            self.read.load(Ordering::Relaxed),
            std::mem::take(&mut bad.counts),
        ))
    }
}

/// The rows of `df` without the bad ones.
pub(super) fn good_rows(df: DataFrame, split: Arc<Split>) -> DataFrame {
    let (state, input) = df.into_parts();
    let state = SessionStateBuilder::new_from_existing(state).with_query_planner(Arc::new(Planner));
    let node = Arc::new(GoodRows { input, split });
    DataFrame::new(state.build(), LogicalPlan::Extension(Extension { node }))
}

/// The step in a logical plan.
struct GoodRows {
    input: LogicalPlan,
    split: Arc<Split>,
}

impl PartialEq for GoodRows {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.split, &other.split) && self.input == other.input
    }
}

impl Eq for GoodRows {}

impl PartialOrd for GoodRows {
    fn partial_cmp(&self, other: &Self) -> Option<Order> {
        (self == other).then_some(Order::Equal)
    }
}

impl Hash for GoodRows {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
    }
}

impl fmt::Debug for GoodRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.split.describe(f)
    }
}

impl UserDefinedLogicalNodeCore for GoodRows {
    fn name(&self) -> &str {
        NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.split.describe(f)
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> DfResult<Self> {
        Ok(Self {
            input: inputs.swap_remove(0),
            split: self.split.clone(),
        })
    }
}

/// DataFusion's planner, which knows `GoodRows` too.
#[derive(Debug)]
struct Planner;

impl QueryPlanner for Planner {
    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn create_physical_plan<'a, 'b, 'c, 'async_trait>(
        &'a self,
        plan: &'b LogicalPlan,
        session: &'c dyn Session,
    ) -> Pin<Box<dyn Future<Output = DfResult<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        'c: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(Self)]);
            planner.create_physical_plan(plan, session).await
        })
    }
}

impl ExtensionPlanner for Planner {
    fn plan_extension<'a, 'b, 'c, 'd, 'e, 'f, 'g, 'h, 'async_trait>(
        &'a self,
        _: &'b dyn PhysicalPlanner,
        node: &'c dyn UserDefinedLogicalNode,
        _: &'d [&'e LogicalPlan],
        inputs: &'f [Arc<dyn ExecutionPlan>],
        _: &'g dyn Session,
        _: &'h PhysicalPlanningContext,
    ) -> Pin<Box<dyn Future<Output = DfResult<Option<Arc<dyn ExecutionPlan>>>> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        'c: 'async_trait,
        'd: 'async_trait,
        'e: 'async_trait,
        'f: 'async_trait,
        'g: 'async_trait,
        'h: 'async_trait,
        Self: 'async_trait,
    {
        let step = node.as_any().downcast_ref::<GoodRows>().map(|node| {
            let step = GoodRowsExec {
                input: inputs[0].clone(),
                split: node.split.clone(),
                metrics: ExecutionPlanMetricsSet::new(),
            };
            Arc::new(step) as Arc<dyn ExecutionPlan>
        });
        Box::pin(ready(Ok(step)))
    }
}

/// The step in a plan that runs.
struct GoodRowsExec {
    input: Arc<dyn ExecutionPlan>,
    split: Arc<Split>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for GoodRowsExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.split.describe(f)
    }
}

impl DisplayAs for GoodRowsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.split.describe(f)
    }
}

impl ExecutionPlan for GoodRowsExec {
    fn name(&self) -> &'static str {
        NAME
    }

    // Taking rows out changes neither the partitions nor the order.
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    // More partitions would mix the rows of a file that is read in one.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            split: self.split.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let split = self.split.clone();
        let good = self.input.execute(partition, ctx)?.then(move |batch| {
            let split = split.clone();
            async move { split.good_rows(batch?).await }
        });
        let good = good.try_filter(|batch| ready(batch.num_rows() > 0));
        let good = good.inspect_ok(move |batch| metrics.record_output(batch.num_rows()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), good)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
