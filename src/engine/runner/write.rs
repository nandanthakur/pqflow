//! Writing one model: `strategy` picks the append, merge, partition or whole rewrite,
//! and `write_model` stages the rows, then puts them in place (`output_write`).
//!
//! Rows always go to the staging path first, so a model that fails keeps its previous
//! output. An append checks its columns against the output before it writes.
//!
//! Bad rows are taken out on the way to the staging path, and are in quarantine before the
//! output changes (`outputs/quarantine`).
//!
//! A SELECT without rows leaves an empty table, not a missing one: a directory output
//! gets one file with the columns and no rows, and the next run starts it again.

use crate::engine::runner::build::Build;
use crate::engine::runner::history::all_versions;
use crate::engine::runner::merge::{Merge, Merged};
use crate::engine::runner::partitions::{
    check_no_null_days, day_text, existing_days, refresh_partitions, rewrite_window,
};
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::output_write::OutputWrite;
use crate::outputs::quarantine::{Aside, Quarantined};
use crate::outputs::remote_output::{Commits, Stop};
use crate::outputs::write_checks::{
    check_append_schema, check_bloom_columns, check_columns, check_parquet_columns, date_setting,
};
use crate::project::dag::Model;
use crate::project::history::with_versions;
use crate::project::settings::{Materialization, Tier};
use crate::project::vars;
use crate::storage::location::Location;
use crate::util::sql::newer_than;
use anyhow::Result;
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

/// What a model run wrote.
pub(super) enum Written {
    Rebuilt(u64),
    /// The whole output, with the rows a `unique_key` run did not replace.
    Merged {
        rows: u64,
        /// With `Build::finds_deleted`, the keys of the rows that it removed.
        deleted: Option<DataFrame>,
    },
    Appended(u64),
    /// A lookback run: rows written, partitions changed, partitions in the output.
    Rewrote {
        rows: u64,
        rewrote: u64,
        partitions: u64,
        /// The output has partitions older than the window.
        older: bool,
    },
    /// A refresh run: rows written, partitions checked and changed, partitions
    /// in the output, and when each partition was last refreshed.
    Refreshed {
        rows: u64,
        checked: u64,
        rewrote: u64,
        partitions: u64,
        refreshed: BTreeMap<String, i64>,
        /// The output had files before this run.
        had_output: bool,
        /// The output has frozen partitions, which this run left alone.
        frozen: bool,
    },
}

/// How a model's output is replaced this run: the snapshots it keeps and, for
/// a directory in remote storage, the run state that records its objects.
#[derive(Clone)]
pub(super) struct ReplaceRun {
    pub(super) root: Location,
    pub(super) run_id: String,
    pub(super) keep: u32,
    pub(super) commits: Commits,
    /// A test's crash (`RunOptions::stop`).
    pub(super) stop: Option<Stop>,
}

/// How a run changes a model's output.
enum Strategy<'m> {
    /// Rewrite the partitions that are due.
    Refresh(&'m [Tier]),
    /// Rewrite the changed partitions of the newest this many days.
    Lookback(u32),
    /// Add the rows past the newest value of this column.
    Append(&'m str),
    /// Replace the output by its rows merged with the changed ones, or
    /// without `existing` rows by the SELECT's newest row per key.
    Merge { updated_at: &'m str, existing: bool },
    /// As `Merge`, but keep the versions of a row that newer ones replace.
    History { updated_at: &'m str },
    /// Replace the output by the SELECT's rows.
    Rebuild,
}

/// `has_rows` is about the output before the run.
fn strategy(model: &Model, has_rows: bool, full_refresh: bool) -> Strategy<'_> {
    let Materialization::Incremental { updated_at } = &model.materialization else {
        return Strategy::Rebuild;
    };
    // A refresh model is never rebuilt as a whole once it has an output.
    if let (true, Some(tiers)) = (has_rows, &model.refresh) {
        return Strategy::Refresh(tiers);
    }
    // Neither is a history, which can't be read again.
    if model.keep_history {
        return Strategy::History { updated_at };
    }
    let existing = has_rows && !full_refresh;
    if !model.unique_key.is_empty() {
        return Strategy::Merge {
            updated_at,
            existing,
        };
    }
    match (existing, model.lookback_days) {
        (false, _) => Strategy::Rebuild,
        (true, Some(days)) => Strategy::Lookback(days),
        (true, None) => Strategy::Append(updated_at),
    }
}

/// What was written, and what the model has in quarantine if it has checks for it.
pub(super) async fn write_model(
    ctx: &SessionContext,
    build: &Build,
) -> Result<(Written, Option<Quarantined>)> {
    let ReplaceRun {
        root, run_id, stop, ..
    } = &build.replace;
    let mut aside = Aside::begin(ctx, &build.model, root, run_id, *stop);
    match write_rows(ctx, build, &mut aside).await {
        Ok(written) => {
            let keeps_rows = !matches!(written, Written::Rebuilt(_));
            let quarantined = aside.settle(keeps_rows).await?;
            Ok((written, quarantined))
        }
        Err(e) => Err(aside.discard(e).await),
    }
}

async fn write_rows(ctx: &SessionContext, build: &Build, aside: &mut Aside<'_>) -> Result<Written> {
    let Build {
        model,
        out,
        refresh,
        replace,
        finds_deleted,
        job,
    } = build;
    let ReplaceRun {
        root,
        run_id,
        commits,
        stop,
        ..
    } = replace;
    let mut write = OutputWrite::begin(ctx, model, out, root, run_id, Some(commits), *stop).await?;
    let output = &write.output;
    let df = match job {
        Some(job) => with_versions(model, ctx.read_table(job.rows().await?)?)?,
        None => vars::plan_model(ctx, model).await?,
    };
    check_columns(model, &df)?;
    check_bloom_columns(model, &df)?;
    check_parquet_columns(model, &df)?;

    let incremental = matches!(model.materialization, Materialization::Incremental { .. });
    let has_rows = incremental && output.has_rows(ctx).await?;
    let full_refresh = refresh.full_refresh || refresh.restart;
    let plans = &refresh.plans;
    match strategy(model, has_rows, full_refresh) {
        Strategy::Refresh(tiers) => {
            check_append_schema(ctx, output, &df).await?;
            refresh_partitions(ctx, df, &mut write, tiers, refresh).await
        }
        Strategy::Lookback(days) => {
            check_append_schema(ctx, output, &df).await?;
            rewrite_window(ctx, df, &mut write, days, plans).await
        }
        Strategy::Append(updated_at) => {
            let watermark = output.max_value(ctx, updated_at).await?;
            check_append_schema(ctx, output, &df).await?;
            let is_new = newer_than(updated_at, watermark, false);
            let df = aside.split(df.filter(is_new.clone())?).await?;
            let rows = staged(&write, write.stage_append(df, plans).await).await?;
            if let Err(e) = aside.put(Some(is_new)).await {
                return Err(write.discard(e).await);
            }
            write.append().await?;
            Ok(Written::Appended(rows))
        }
        Strategy::Merge {
            updated_at,
            existing,
        } => {
            let merge = Merge {
                updated_at,
                existing,
                finds_deleted: *finds_deleted,
            };
            let Merged { rows, deleted } = merge.rows(ctx, output, df, plans).await?;
            match replace_whole(rows, &write, replace.keep, plans).await? {
                Written::Rebuilt(rows) if existing => Ok(Written::Merged { rows, deleted }),
                written => Ok(written),
            }
        }
        Strategy::History { updated_at } => {
            let df = all_versions(ctx, output, df, updated_at, has_rows, refresh).await?;
            match replace_whole(df, &write, replace.keep, plans).await? {
                Written::Rebuilt(rows) if has_rows => Ok(Written::Merged {
                    rows,
                    deleted: None,
                }),
                written => Ok(written),
            }
        }
        Strategy::Rebuild => {
            if let Some(setting) = date_setting(model) {
                check_no_null_days(&df, model, setting).await?;
            }
            let df = aside.split(df).await?;
            let rows = staged(&write, write.stage_whole(df, plans).await).await?;
            if let Err(e) = aside.put(None).await {
                return Err(write.discard(e).await);
            }
            let written = put_whole(rows, &write, replace.keep).await?;
            match (written, &model.refresh) {
                (Written::Rebuilt(rows), Some(_)) => {
                    first_refresh(ctx, rows, &write.current().await, refresh.now).await
                }
                (written, _) => Ok(written),
            }
        }
    }
}

/// The rows staged; a write that failed leaves nothing behind.
async fn staged(write: &OutputWrite<'_>, rows: Result<u64>) -> Result<u64> {
    match rows {
        Ok(rows) => Ok(rows),
        Err(e) => {
            let e = e.context(format!("writing model '{}'", write.output.model.name));
            Err(write.discard(e).await)
        }
    }
}

/// Write `df` in place of the whole output.
async fn replace_whole(
    df: DataFrame,
    write: &OutputWrite<'_>,
    keep: u32,
    plans: &Plans,
) -> Result<Written> {
    let rows = staged(write, write.stage_whole(df, plans).await).await?;
    put_whole(rows, write, keep).await
}

/// Put the `rows` that are staged in place of the whole output.
async fn put_whole(rows: u64, write: &OutputWrite<'_>, keep: u32) -> Result<Written> {
    if let Err(e) = write.replace(keep).await {
        let name = &write.output.model.name;
        let e = e.context(format!("replacing the output of model '{name}'"));
        return Err(write.discard(e).await);
    }
    Ok(Written::Rebuilt(rows))
}

/// The first run of a `refresh` model wrote `rows` to `output`: every
/// partition in it is new, so checked and rewritten.
async fn first_refresh(
    ctx: &SessionContext,
    rows: u64,
    output: &Output<'_>,
    now: i64,
) -> Result<Written> {
    let days = match output.is_built(ctx).await? {
        true => existing_days(ctx, output).await?,
        false => BTreeSet::new(),
    };
    let partitions = days.len() as u64;
    Ok(Written::Refreshed {
        rows,
        checked: partitions,
        rewrote: partitions,
        partitions,
        refreshed: days.iter().map(|d| (day_text(*d), now)).collect(),
        had_output: false,
        frozen: false,
    })
}
