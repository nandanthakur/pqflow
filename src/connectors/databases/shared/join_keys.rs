//! A scan that sends the keys of a join to the database, so that a large table joined to a small
//! one returns only the rows that can match.
//!
//! DataFusion offers a scan the filter of the hash join above it (a dynamic filter), which is
//! empty until the join has read its small side. A join asks for rows of its large side only
//! after that, so the query is written when the first rows are asked for. The scan never waits
//! for a filter itself: one of an `ORDER BY … LIMIT` is complete only after the scan has ended.
//!
//! A filter names the keys when they are few (`JOIN_KEYS` in `session.rs`), or else the smallest
//! and the largest. A long list can make MySQL slower than reading the whole table.
//! The join checks every row again, so a filter may let too many through, never too few.

use super::scan::Source;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::ScalarValue;
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{self, binary_expr, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, Literal,
};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{
    apply_expression_roots, Boundedness, EmissionType, SchedulingType,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, Partitioning,
    PlanProperties,
};
use datafusion::prelude::{lit, Expr};
use futures::{stream, StreamExt, TryStreamExt};
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub(crate) struct JoinKeyScan {
    source: Arc<dyn Source>,
    schema: SchemaRef,
    projection: Vec<usize>,
    filters: Vec<Expr>,
    joins: Vec<Arc<dyn PhysicalExpr>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl JoinKeyScan {
    /// `schema` is that of the columns in `projection`. There is no limit: one below a join's
    /// filter would cut rows that the filter has not seen yet.
    pub(crate) fn new(
        source: Arc<dyn Source>,
        schema: SchemaRef,
        projection: Vec<usize>,
        filters: Vec<Expr>,
    ) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            source,
            schema,
            projection,
            filters,
            joins: Vec::new(),
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// The rows the joins may need, as far as they are known now.
    fn rows(&self, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut filters = self.filters.clone();
        for join in &self.joins {
            match completed(join)?.and_then(|filter| condition(&filter, &self.schema)) {
                Some(filter) if is_false(&filter) => {
                    let empty = EmptyRecordBatchStream::new(Arc::clone(&self.schema));
                    return Ok(Box::pin(empty));
                }
                // Apart, so that one the database can't check doesn't keep the others here.
                Some(filter) => filters.extend(split_conjunction_owned(filter)),
                None => {}
            }
        }
        let schema = Arc::clone(&self.schema);
        let source = Arc::clone(&self.source);
        let scan = source.scan(schema, &self.projection, &filters, None);
        Ok(scan.execute(ctx))
    }
}

impl DisplayAs for JoinKeyScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let columns: Vec<_> = self.schema.fields().iter().map(|c| c.name()).collect();
        write!(f, "DatabaseScan: {:?}, projection={columns:?}", self.source)?;
        for join in &self.joins {
            write!(f, ", join keys={join}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for JoinKeyScan {
    fn name(&self) -> &'static str {
        "DatabaseScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    // A join fills its filter only when it finds it here.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(&self.joins, f)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        offered: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut scan = self.clone();
        if phase == FilterPushdownPhase::Post {
            let filters = offered.parent_filters.iter().map(|offer| &offer.filter);
            let dynamic = filters.filter(|filter| filter.is::<DynamicFilterPhysicalExpr>());
            scan.joins.extend(dynamic.cloned());
        }
        // Whoever offered a filter still has to check the rows.
        let answer = FilterPushdownPropagation::all_unsupported(offered);
        Ok(answer.with_updated_node(Arc::new(scan)))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let rows = if self.joins.is_empty() {
            self.rows(ctx)?
        } else {
            let scan = self.clone();
            let rows = stream::once(async move { scan.rows(ctx) }).try_flatten();
            Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows))
        };
        let counted = rows.inspect(move |batch| {
            if let Ok(batch) = batch {
                metrics.record_output(batch.num_rows());
            }
        });
        let counted = RecordBatchStreamAdapter::new(self.schema(), counted);
        Ok(make_cooperative(Box::pin(counted)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// What a dynamic filter has become, once it will not change any more.
fn completed(filter: &Arc<dyn PhysicalExpr>) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    match filter.downcast_ref::<DynamicFilterPhysicalExpr>() {
        Some(filter) if filter.is_complete() => filter.current().map(Some),
        _ => Ok(None),
    }
}

/// `filter` as a filter on a table's columns, true for at least every row `filter` is true for;
/// `None` when it says nothing about them. It is `false` when no row can match.
fn condition(filter: &Arc<dyn PhysicalExpr>, schema: &SchemaRef) -> Option<Expr> {
    if let Some(literal) = filter.downcast_ref::<Literal>() {
        return (literal.value() == &ScalarValue::Boolean(Some(false))).then(|| lit(false));
    }
    if let Some(list) = filter.downcast_ref::<InListExpr>() {
        return one_of(list, schema);
    }
    if let Some(partitions) = filter.downcast_ref::<CaseExpr>() {
        return widest(partitions, schema);
    }
    let binary = filter.downcast_ref::<BinaryExpr>()?;
    match binary.op() {
        Operator::And => {
            let (left, right) = (
                condition(binary.left(), schema),
                condition(binary.right(), schema),
            );
            match (left, right) {
                (Some(no), _) | (_, Some(no)) if is_false(&no) => Some(no),
                // A join with one key gives the range of its keys and then the keys.
                (Some(_), Some(keys @ Expr::InList(_))) => Some(keys),
                (Some(left), Some(right)) => Some(left.and(right)),
                (left, right) => left.or(right),
            }
        }
        op @ (Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) => {
            let (column, data_type) = column(binary.left(), schema)?;
            let value = binary.right().downcast_ref::<Literal>()?.value();
            if value.is_null() {
                return Some(lit(false));
            }
            // One the column can't hold is still compared as it is.
            let value = value.cast_to(&data_type).unwrap_or_else(|_| value.clone());
            Some(binary_expr(column, *op, lit(value)))
        }
        _ => None,
    }
}

fn is_false(filter: &Expr) -> bool {
    matches!(filter, Expr::Literal(ScalarValue::Boolean(Some(false)), _))
}

/// The ranges that hold those of every partition: a join of many keys may have a filter for the
/// keys of each, and pick one by a hash that the database doesn't know.
fn widest(partitions: &CaseExpr, schema: &SchemaRef) -> Option<Expr> {
    // Otherwise the keys of some partition are not known.
    if !is_false(&condition(partitions.else_expr()?, schema)?) {
        return None;
    }
    let mut widest: Option<Vec<Expr>> = None;
    for (_, filter) in partitions.when_then_expr() {
        let filter = condition(filter, schema)?;
        if is_false(&filter) {
            continue;
        }
        let ranges = split_conjunction_owned(filter);
        widest = Some(match widest {
            None => ranges,
            Some(others) if others.len() == ranges.len() => {
                let both = others.into_iter().zip(ranges);
                both.map(|(a, b)| wider(a, b)).collect::<Option<_>>()?
            }
            Some(_) => return None,
        });
    }
    let all = widest.map(|ranges| ranges.into_iter().reduce(Expr::and));
    all.unwrap_or(Some(lit(false)))
}

/// The one of two bounds on the same side of a column that lets more through.
fn wider(a: Expr, b: Expr) -> Option<Expr> {
    fn parts(bound: &Expr) -> Option<(&Expr, Operator, &ScalarValue)> {
        let Expr::BinaryExpr(logical_expr::BinaryExpr { left, op, right }) = bound else {
            return None;
        };
        match right.as_ref() {
            Expr::Literal(value, _) => Some((left, *op, value)),
            _ => None,
        }
    }
    let ((column, op, a_value), (b_column, b_op, b_value)) = (parts(&a)?, parts(&b)?);
    if (column, op) != (b_column, b_op) {
        return None;
    }
    let order = a_value.partial_cmp(b_value)?;
    let first = match op {
        Operator::GtEq => order.is_le(),
        Operator::LtEq => order.is_ge(),
        _ => return None,
    };
    Some(if first { a } else { b })
}

/// The list has an item for every row of the small side, NULLs and repeated keys included.
fn one_of(list: &InListExpr, schema: &SchemaRef) -> Option<Expr> {
    if list.negated() {
        return None;
    }
    let (column, data_type) = column(list.expr(), schema)?;
    let mut seen = HashSet::new();
    let mut keys = Vec::new();
    for item in list.list() {
        let value = item.downcast_ref::<Literal>()?.value();
        // Nothing equals a NULL, nor a key the column can't hold.
        let Ok(value) = value.cast_to(&data_type) else {
            continue;
        };
        if !value.is_null() && seen.insert(value.clone()) {
            keys.push(lit(value));
        }
    }
    Some(match keys.is_empty() {
        true => lit(false),
        false => column.in_list(keys, false),
    })
}

/// A table's column and its type, also below a cast to the type of the other side's key that
/// changes no value.
fn column(key: &Arc<dyn PhysicalExpr>, schema: &SchemaRef) -> Option<(Expr, DataType)> {
    if let Some(cast) = key.downcast_ref::<CastExpr>() {
        let (column, data_type) = column(cast.expr(), schema)?;
        return keeps_values(&data_type, cast.cast_type()).then_some((column, data_type));
    }
    let field = schema.field(key.downcast_ref::<Column>()?.index());
    let column = Expr::Column(datafusion::common::Column::from_name(field.name()));
    Some((column, field.data_type().clone()))
}

fn keeps_values(from: &DataType, to: &DataType) -> bool {
    use DataType::{LargeUtf8, Utf8, Utf8View};
    match (from, to) {
        (Utf8, Utf8 | LargeUtf8 | Utf8View) => true,
        _ if from.is_integer() && to.is_integer() => {
            let (narrow, wide) = (from.primitive_width(), to.primitive_width());
            match (from.is_signed_integer(), to.is_signed_integer()) {
                (true, true) | (false, false) => narrow <= wide,
                (false, true) => narrow < wide,
                (true, false) => false,
            }
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::databases::shared::scan::provider;
    use datafusion::arrow::array::{Int32Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_plan::streaming::PartitionStream;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Mutex;

    /// A table of four rows that runs no filter and keeps those of every query it gets.
    #[derive(Debug)]
    struct Fake {
        schema: SchemaRef,
        queries: Arc<Mutex<Vec<String>>>,
    }

    impl Source for Fake {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn filters(&self, _: &Expr) -> bool {
            true
        }

        fn join_keys(&self) -> bool {
            true
        }

        fn scan(
            self: Arc<Self>,
            schema: SchemaRef,
            projection: &[usize],
            filters: &[Expr],
            _: Option<usize>,
        ) -> Arc<dyn PartitionStream> {
            let filters: Vec<String> = filters.iter().map(|f| f.to_string()).collect();
            Arc::new(Rows {
                batch: rows(&self.schema).project(projection).unwrap(),
                query: filters.join(" & "),
                source: self,
                schema,
            })
        }
    }

    #[derive(Debug)]
    struct Rows {
        source: Arc<Fake>,
        query: String,
        batch: RecordBatch,
        schema: SchemaRef,
    }

    impl PartitionStream for Rows {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.source.queries.lock().unwrap().push(self.query.clone());
            let rows = stream::iter([Ok(self.batch.clone())]);
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows))
        }
    }

    fn rows(schema: &SchemaRef) -> RecordBatch {
        let ids = Int32Array::from(vec![Some(1), Some(2), None, Some(4)]);
        let names = StringArray::from(vec![Some("a"), Some("b"), Some("c"), None]);
        RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(names)]).unwrap()
    }

    /// The rows of `sql`, which reads the table `t`, and the filters of the queries it made.
    async fn run(config: SessionConfig, sql: &str) -> (Result<usize>, Vec<String>) {
        let queries = Arc::new(Mutex::new(Vec::new()));
        let fake = Fake {
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, true),
                Field::new("name", DataType::Utf8, true),
            ])),
            queries: queries.clone(),
        };
        let ctx = SessionContext::new_with_config(config);
        ctx.register_table("t", provider(fake)).unwrap();
        let rows = ctx.sql(sql).await.unwrap().collect().await;
        let rows = rows.map(|batches| batches.iter().map(|b| b.num_rows()).sum());
        let queries = queries.lock().unwrap().clone();
        (rows, queries)
    }

    async fn queries(sql: &str) -> Vec<String> {
        let (rows, queries) = run(SessionConfig::new(), sql).await;
        rows.unwrap();
        queries
    }

    #[tokio::test]
    async fn a_few_keys_are_a_list_without_repeats_and_nulls() {
        let sql = "SELECT t.name FROM t JOIN (VALUES (2), (4), (4), (NULL)) k(id) ON t.id = k.id";
        assert_eq!(queries(sql).await, ["id IN ([Int32(2), Int32(4)])"]);
        let sql = "SELECT t.id FROM t JOIN (VALUES ('a'), ('x')) k(name) ON t.name = k.name";
        assert_eq!(queries(sql).await, ["name IN ([Utf8(\"a\"), Utf8(\"x\")])"]);
    }

    #[tokio::test]
    async fn many_keys_are_a_range() {
        let sql = "SELECT t.name FROM generate_series(2, 5000) k(id) JOIN t ON t.id = k.id";
        assert_eq!(queries(sql).await, ["id >= Int32(2) & id <= Int32(5000)"]);
    }

    #[tokio::test]
    async fn two_keys_are_a_range_each_beside_the_filters_of_the_query() {
        let sql = "SELECT t.id FROM t JOIN (VALUES (1, 'a'), (2, 'b')) k(id, name) \
                   ON t.id = k.id AND t.name = k.name WHERE t.id < 9";
        let queries = queries(sql).await;
        assert_eq!(queries.len(), 1);
        let filters: Vec<&str> = queries[0].split(" & ").collect();
        assert_eq!(filters[0], "id < Int32(9)");
        for expected in [
            "id >= Int32(1)",
            "id <= Int32(2)",
            "name >= Utf8(\"a\")",
            "name <= Utf8(\"b\")",
        ] {
            assert!(filters.contains(&expected), "{filters:?}");
        }
    }

    #[tokio::test]
    async fn a_join_in_partitions_sends_its_keys_too() {
        let mut config = SessionConfig::new().with_target_partitions(4);
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = 0;
        optimizer.hash_join_single_partition_threshold_rows = 0;
        // Close together and far apart: DataFusion looks them up in other ways.
        for (step, last, matches) in [(1, 5001, 2), (100_000, 499_900_002, 1)] {
            let sql = format!(
                "SELECT t.name FROM (SELECT (value - 2) * {step} + 2 AS id \
                 FROM generate_series(2, 5001)) k JOIN t ON t.id = k.id"
            );
            let (rows, queries) = run(config.clone(), &sql).await;
            assert_eq!(rows.unwrap(), matches);
            assert_eq!(queries, [format!("id >= Int32(2) & id <= Int32({last})")]);
        }
    }

    #[tokio::test]
    async fn no_key_means_no_query() {
        for keys in [
            "(SELECT value FROM generate_series(1, 9) WHERE value > 9)",
            "(VALUES (CAST(NULL AS INT)), (NULL))",
            // No column of the type INT has them.
            "(VALUES (5000000000), (6000000000))",
        ] {
            let sql = format!("SELECT t.name FROM {keys} k(id) JOIN t ON t.id = k.id");
            let (rows, queries) = run(SessionConfig::new(), &sql).await;
            assert_eq!(rows.unwrap(), 0, "{keys}");
            assert!(queries.is_empty(), "{keys}: {queries:?}");
        }
    }

    #[tokio::test]
    async fn a_small_side_that_fails_means_no_query() {
        let sql = "SELECT t.name FROM (SELECT 4 / (value - 3) AS id FROM generate_series(1, 9)) k \
                   JOIN t ON t.id = k.id";
        let (rows, queries) = run(SessionConfig::new(), sql).await;
        assert!(rows.unwrap_err().to_string().contains("ivide by zero"));
        assert!(queries.is_empty());
    }

    /// Its filter is complete only after the scan has ended.
    #[tokio::test]
    async fn the_first_rows_of_an_order_are_not_waited_for() {
        assert_eq!(queries("SELECT id FROM t ORDER BY id LIMIT 2").await, [""]);
    }

    #[tokio::test]
    async fn keys_stay_out_of_what_they_would_change() {
        for sql in [
            "SELECT t.id FROM (SELECT id FROM t LIMIT 1) t \
             JOIN (VALUES (2), (4)) k(id) ON t.id = k.id",
            "SELECT t.id FROM t LEFT JOIN (VALUES (2), (4)) k(id) ON t.id = k.id",
            "SELECT t.id FROM t JOIN (VALUES (2), (NULL)) k(id) \
             ON t.id IS NOT DISTINCT FROM k.id",
        ] {
            assert_eq!(queries(sql).await, [""], "{sql}");
        }
    }

    #[test]
    fn only_casts_that_change_no_value_are_looked_through() {
        use DataType::*;
        for (from, to, keeps) in [
            (Int32, Int64, true),
            (Int64, Int32, false),
            (UInt32, Int64, true),
            (UInt32, Int32, false),
            (UInt8, UInt64, true),
            (Int8, UInt64, false),
            (Utf8, Utf8View, true),
            (Int32, Float64, false),
            (Int32, Utf8, false),
        ] {
            assert_eq!(keeps_values(&from, &to), keeps, "{from} to {to}");
        }
    }
}
