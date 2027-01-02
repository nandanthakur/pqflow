//! DataFusion sessions, and how a `memory_limit` shapes them: the spilling pool,
//! the partitions each operator gets, and the error that names the limit.

use crate::project::config::{Config, MemoryLimit};
use crate::project::dag::Model;
use crate::project::exact_decimals;
use crate::project::functions;
use crate::storage::parquet_footer::FIRST_READ_BYTES;
use crate::util::errors::causes;
use anyhow::Result;
use datafusion::error::DataFusionError;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use std::sync::Arc;

/// A SessionContext with no tables and no object stores registered, for what reads no SQL of the
/// project. One that does needs `project_session`.
pub(crate) fn session() -> Result<SessionContext> {
    session_with(None)
}

/// One that reads SQL as the project's settings say.
pub(crate) fn project_session(
    config: &Config,
    limit: Option<&MemoryLimit>,
) -> Result<SessionContext> {
    let mut ctx = session_with(limit)?;
    functions::turn_on(&mut ctx, &config.keys)?;
    if config.exact_decimals {
        exact_decimals::turn_on(&mut ctx)?;
    }
    Ok(ctx)
}

/// The most different keys of a join that a scan gets one by one, and not as a range.
/// Measured on a database table of 5M rows with 100,000 keys: a join to 1,000 of them took
/// Postgres a seventh of the time of one that reads the whole table, and MySQL three quarters.
/// With 3,000 and an index on the key, MySQL took twice as long as without a list.
const JOIN_KEYS: usize = 1000;

/// The most memory those keys may take. DataFusion counts the buffers they are in, and a join in
/// parts has one for 8,192 rows in each: with 8 CPUs its own 128 KB is too little for any key.
const JOIN_KEYS_SIZE: usize = 4 * 1024 * 1024;

fn session_with(limit: Option<&MemoryLimit>) -> Result<SessionContext> {
    let runtime = runtime_builder(limit).build_arc()?;
    let mut config = SessionConfig::new();
    let optimizer = &mut config.options_mut().optimizer;
    optimizer.hash_join_inlist_pushdown_max_distinct_values = JOIN_KEYS;
    optimizer.hash_join_inlist_pushdown_max_size = JOIN_KEYS_SIZE;
    // DataFusion's own 512 KB is mostly rows, read from every file that is planned.
    config.options_mut().execution.parquet.metadata_size_hint = Some(FIRST_READ_BYTES as usize);
    if let Some(limit) = limit {
        fit_to_limit(&mut config, limit, 1);
    }
    Ok(SessionContext::new_with_config_rt(config, runtime))
}

/// The memory one partition of an operator needs to spill rather than fail.
/// Measured on 10M rows: a DISTINCT, a window and a sort in one SELECT failed
/// with 64 MB per partition, and three such models at once with 128 MB each.
const PARTITION_BYTES: u64 = 256 << 20;

/// How many partitions each operator gets when `models` share a pool of
/// `limit`: one per `PARTITION_BYTES` of a model's share, at most `cpus`.
fn limited_partitions(limit: &MemoryLimit, models: usize, cpus: usize) -> usize {
    let share = limit.bytes / models.max(1) as u64;
    usize::try_from(share / PARTITION_BYTES).map_or(cpus, |n| n.clamp(1, cpus.max(1)))
}

/// Partitions of one operator each take an equal share of a fair pool and a
/// sort reserves 10 MB for its merge by default, so under a small pool many
/// partitions leave nothing for each other's merge and fail instead of
/// spilling. A small pool therefore gets one partition, which has all of it,
/// and the reservation is capped at a quarter of it.
fn fit_to_limit(config: &mut SessionConfig, limit: &MemoryLimit, models: usize) {
    let cpus = SessionConfig::new().target_partitions();
    let execution = &mut config.options_mut().execution;
    execution.target_partitions = limited_partitions(limit, models, cpus);
    let quarter = usize::try_from(limit.bytes / 4).unwrap_or(usize::MAX);
    execution.sort_spill_reservation_bytes = execution.sort_spill_reservation_bytes.min(quarter);
}

fn runtime_builder(limit: Option<&MemoryLimit>) -> RuntimeEnvBuilder {
    // DataFusion caches directory listings forever by default; pqflow appends
    // to model directories and re-reads them in the same session, so a cached
    // listing would hide the new files.
    let builder = RuntimeEnvBuilder::new()
        .with_cache_manager(CacheManagerConfig::default().with_list_files_cache_limit(0));
    match limit {
        // Not `with_memory_limit`: its pool never spills.
        Some(limit) => {
            let bytes = usize::try_from(limit.bytes).unwrap_or(usize::MAX);
            builder.with_memory_pool(Arc::new(FairSpillPool::new(bytes)))
        }
        None => builder,
    }
}

/// The context a model builds in: the shared one without a limit, else a copy
/// with as many partitions as its pool allows: its own pool, or the run's,
/// which up to `sharing` queries use at once.
pub(crate) fn model_context(
    ctx: &SessionContext,
    model: &Model,
    run_limit: Option<&MemoryLimit>,
    sharing: usize,
) -> Result<SessionContext> {
    let Some(limit) = &model.memory_limit else {
        return Ok(sharing_context(ctx, run_limit, sharing));
    };
    let runtime = runtime_builder(Some(limit))
        .with_object_store_registry(ctx.runtime_env().object_store_registry.clone())
        .build_arc()?;
    let state = SessionStateBuilder::new_from_existing(ctx.state()).with_runtime_env(runtime);
    Ok(fitted(state, limit, 1))
}

/// The context of a query that shares the run's pool with others, `sharing` in all.
pub(crate) fn sharing_context(
    ctx: &SessionContext,
    run_limit: Option<&MemoryLimit>,
    sharing: usize,
) -> SessionContext {
    match run_limit {
        Some(limit) => {
            let state = SessionStateBuilder::new_from_existing(ctx.state());
            fitted(state, limit, sharing)
        }
        None => ctx.clone(),
    }
}

/// A copy of a context. It shares the catalog and the object store registry, so it sees
/// every table registered so far.
fn fitted(state: SessionStateBuilder, limit: &MemoryLimit, sharing: usize) -> SessionContext {
    let mut state = state.build();
    fit_to_limit(state.config_mut(), limit, sharing);
    SessionContext::new_with_state(state)
}

/// Whether `e` is that one side of a hash join didn't fit in the memory. It can't spill.
pub(crate) fn join_is_too_large(e: &anyhow::Error) -> bool {
    exhausted(e).is_some_and(|message| message.contains("for HashJoinInput"))
}

/// A copy of `ctx` that joins by sorting both sides, which can spill. It is slower where a hash
/// join fits.
pub(crate) fn sorting_joins(ctx: &SessionContext) -> SessionContext {
    let mut state = ctx.state();
    let options = state.config_mut().options_mut();
    options.optimizer.prefer_hash_join = false;
    // With one partition DataFusion takes a hash join whatever the option says.
    let execution = &mut options.execution;
    execution.target_partitions = execution.target_partitions.max(2);
    SessionContext::new_with_state(state)
}

/// What the memory pool refused, if that is why `e` failed.
pub(crate) fn exhausted(e: &anyhow::Error) -> Option<&str> {
    causes(e).into_iter().find_map(|cause| {
        match cause.downcast_ref::<DataFusionError>()?.find_root() {
            DataFusionError::ResourcesExhausted(message) => Some(message.as_str()),
            _ => None,
        }
    })
}

/// Say which model and limit a `ResourcesExhausted` failure hit, and what to
/// set when it was the open files of a partitioned write.
pub(crate) fn name_limit(
    e: anyhow::Error,
    model: &Model,
    run_limit: Option<&MemoryLimit>,
) -> anyhow::Error {
    let Some(message) = exhausted(&e) else {
        return e;
    };
    // The pool names the operator it refused. Row groups are buffered per open
    // file and can't spill, so many partitions need many of them at once.
    let hint = if !model.partition_by.is_empty() && message.contains("for ParquetSink(") {
        "; every open partition buffers a row group: set a smaller max_row_group_size, such as \
         10000 (the files get slightly larger), or raise the limit"
    } else {
        ""
    };
    match (&model.memory_limit, run_limit) {
        (Some(limit), _) => anyhow::anyhow!(
            "model '{}' exceeded its memory_limit of {}: {e:#}{hint}",
            model.name,
            limit.text
        ),
        (None, Some(limit)) => anyhow::anyhow!(
            "model '{}' exceeded the memory_limit of {}: {e:#}{hint}",
            model.name,
            limit.text
        ),
        // No limit anywhere: not a limit failure, so leave the error alone.
        (None, None) => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partitions_scale_with_a_models_share_of_the_limit() {
        for (limit, models, cpus, expected) in [
            ("8MB", 1, 8, 1),
            ("511MB", 1, 8, 1),
            ("512MB", 1, 8, 2),
            ("2GB", 1, 8, 8),
            ("16GB", 1, 8, 8),
            ("2GB", 1, 4, 4),
            // Models running at once share the pool.
            ("2GB", 3, 8, 2),
            ("2GB", 8, 8, 1),
            ("2GB", 20, 8, 1),
            ("2GB", 0, 8, 8),
        ] {
            let limit = MemoryLimit::parse(limit).unwrap();
            let partitions = limited_partitions(&limit, models, cpus);
            assert_eq!(partitions, expected, "{} {models} {cpus}", limit.text);
        }
    }
}
