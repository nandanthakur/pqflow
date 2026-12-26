//! Rows computed once and read several times: `lookback`, `refresh`,
//! `target_rows_per_file` and `unique_key` run a model's SELECT once and then
//! query the result. Without a memory limit they are kept in memory. With one
//! they go to DataFusion's temporary files, because a memory pool doesn't
//! count a table held in memory.
//!
//! A table in temporary files doesn't know its row count, so DataFusion can't pick
//! the smaller side of a join with it: the query has to put that side on the left.
//! `tests/cached_rows.rs` measures the peak memory with a counting allocator.

use crate::outputs::executed_plans::Plans;
use anyhow::Result;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::datasource::MemTable;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{
    collect_partitioned, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties,
    SpillManager,
};
use datafusion::prelude::*;
use std::future::poll_fn;
use std::sync::Arc;
use tokio::task::JoinSet;

/// Run `df` once and read its rows back from the cache. The executed plan is
/// kept under the label `select`.
pub(crate) async fn cache_rows(df: DataFrame, plans: &Plans) -> Result<DataFrame> {
    Ok(cache_rows_sized(df, plans).await?.0)
}

/// `cache_rows`, with about how many bytes the rows take in memory.
pub(crate) async fn cache_rows_sized(df: DataFrame, plans: &Plans) -> Result<(DataFrame, usize)> {
    let task_ctx = Arc::new(df.task_ctx());
    let context = SessionContext::new_with_state(df.clone().into_parts().0);
    let plan = df.create_physical_plan().await?;
    let limited = matches!(
        task_ctx.memory_pool().memory_limit(),
        MemoryLimit::Finite(_)
    );
    let (rows, bytes) = if limited {
        let (table, bytes) = spill(&plan, task_ctx).await?;
        (context.read_table(Arc::new(table))?, bytes)
    } else {
        let partitions = collect_partitioned(plan.clone(), task_ctx).await?;
        let batches = partitions.iter().flatten();
        let bytes = batches.map(get_record_batch_memory_size).sum();
        let table = MemTable::try_new(plan.schema(), partitions)?;
        (context.read_table(Arc::new(table))?, bytes)
    };
    plans.push("select", &plan);
    Ok((rows, bytes))
}

/// Run `plan` into one temporary file per partition; also the bytes written. The
/// table owns the files: they are deleted with it, or here if a partition fails.
async fn spill(
    plan: &Arc<dyn ExecutionPlan>,
    task_ctx: Arc<TaskContext>,
) -> Result<(StreamingTable, usize)> {
    let schema = plan.schema();
    let metrics = SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
    let manager = SpillManager::new(task_ctx.runtime_env(), metrics.clone(), schema.clone());
    // All at once: a repartition buffers the rows of a partition nobody reads.
    let mut writes = JoinSet::new();
    for partition in 0..plan.output_partitioning().partition_count() {
        let rows = plan.execute(partition, task_ctx.clone())?;
        writes.spawn(write(manager.clone(), rows));
    }
    let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
    while let Some(written) = writes.join_next().await {
        partitions.push(Arc::new(Spilled {
            manager: manager.clone(),
            file: written??,
        }));
    }
    let table = StreamingTable::try_new(schema, partitions)?;
    Ok((table, metrics.spilled_bytes.value()))
}

/// `None` when there are no rows.
async fn write(
    manager: SpillManager,
    mut rows: SendableRecordBatchStream,
) -> datafusion::error::Result<Option<Arc<dyn SpillFile>>> {
    let mut file = manager.create_in_progress_file("cached rows")?;
    while let Some(batch) = poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
        let batch: RecordBatch = batch?;
        if batch.num_rows() > 0 {
            file.append_batch(&batch)?;
        }
    }
    file.finish()
}

/// The rows of one temporary file (or none), read from the start by every query.
struct Spilled {
    manager: SpillManager,
    file: Option<Arc<dyn SpillFile>>,
}

impl std::fmt::Debug for Spilled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = self.file.as_ref().and_then(|file| file.path());
        f.debug_struct("Spilled").field("file", &path).finish()
    }
}

impl PartitionStream for Spilled {
    fn schema(&self) -> &SchemaRef {
        self.manager.schema()
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = self.schema().clone();
        let Some(file) = &self.file else {
            return Box::pin(EmptyRecordBatchStream::new(schema));
        };
        match self.manager.read_spill_as_stream(file.clone(), None) {
            Ok(rows) => rows,
            // The signature has no Result, so the error is the stream's only item.
            Err(e) => {
                let mut failed = RecordBatchReceiverStream::builder(schema, 1);
                failed.spawn(async { Err(e) });
                failed.build()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    fn limited() -> SessionContext {
        let pool = Arc::new(FairSpillPool::new(64 << 20));
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(pool);
        let config = SessionConfig::new().with_target_partitions(3);
        SessionContext::new_with_config_rt(config, runtime.build_arc().unwrap())
    }

    fn on_disk(ctx: &SessionContext) -> u64 {
        ctx.runtime_env().disk_manager.used_disk_space()
    }

    #[tokio::test]
    async fn a_limited_cache_is_on_disk_until_it_is_dropped() {
        let ctx = limited();
        let sql = "SELECT value AS id, 'x' AS text FROM generate_series(1, 20000)";
        let df = ctx.sql(sql).await.unwrap();
        let (rows, bytes) = cache_rows_sized(df, &Plans::default()).await.unwrap();
        assert!(on_disk(&ctx) > 0);
        assert!(bytes > 20_000 * 8, "{bytes}");
        for _ in 0..2 {
            assert_eq!(rows.clone().count().await.unwrap(), 20_000);
        }
        drop(rows);
        assert_eq!(on_disk(&ctx), 0);
    }

    #[tokio::test]
    async fn a_failed_query_leaves_no_file() {
        let ctx = limited();
        // The last rows fail, after others were written.
        let sql = "SELECT 10 / (value - 20000) AS n FROM generate_series(1, 20000)";
        let df = ctx.sql(sql).await.unwrap();
        let error = cache_rows(df, &Plans::default()).await.unwrap_err();
        assert!(format!("{error:#}").contains("ivide by zero"), "{error:#}");
        assert_eq!(on_disk(&ctx), 0);
    }

    #[tokio::test]
    async fn a_query_without_rows_keeps_its_columns() {
        let ctx = limited();
        let df = ctx.sql("SELECT 1 AS id WHERE false").await.unwrap();
        let rows = cache_rows(df, &Plans::default()).await.unwrap();
        assert_eq!(rows.schema().fields()[0].name(), "id");
        assert_eq!(rows.count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn without_a_limit_nothing_is_written() {
        let ctx = SessionContext::new();
        let df = ctx.sql("SELECT 1 AS id").await.unwrap();
        let (rows, bytes) = cache_rows_sized(df, &Plans::default()).await.unwrap();
        assert_eq!(on_disk(&ctx), 0);
        assert!(bytes >= 8, "{bytes}");
        assert_eq!(rows.count().await.unwrap(), 1);
    }
}
