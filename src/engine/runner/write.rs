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
use crate::engine::runner::by_value::ByValue;
use crate::engine::runner::erase::Marks;
use crate::engine::runner::history::{all_versions, History};
use crate::engine::runner::late;
use crate::engine::runner::left_out::{Found, LeftOut};
use crate::engine::runner::merge::{Merge, Merged};
use crate::engine::runner::partitions::{
    check_no_null_days, day_text, existing_days, refresh_partitions, rewrite_window,
};
use crate::events::event::{Event, Events};
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::output_write::OutputWrite;
use crate::outputs::quarantine::{Again, Aside, Quarantined};
use crate::outputs::remote_output::{stop_at, Commits, Stop};
use crate::outputs::row_cache::cache_rows;
use crate::outputs::snapshot::new_run_id;
use crate::outputs::widen;
use crate::outputs::write_checks::{
    check_append_schema, check_bloom_columns, check_columns, check_parquet_columns, date_setting,
};
use crate::project::dag::Model;
use crate::project::history::with_versions;
use crate::project::kept_values::{kept, not_kept};
use crate::project::settings::{Materialization, Tier};
use crate::project::vars;
use crate::storage::location::Location;
use crate::util::sql::newer_than;
use anyhow::{Context, Result};
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// What a model run wrote.
pub(super) enum Written {
    Rebuilt(u64),
    /// The whole output, with the rows a `unique_key` run did not replace.
    Merged {
        rows: u64,
        /// Whether the output had keys that `erase_when` erased.
        erased: bool,
        /// With `Build::finds_deleted`, the keys of the rows that it removed.
        deleted: Option<DataFrame>,
    },
    Appended {
        rows: u64,
        /// Those of them that have the time of the newest row before the run.
        added: Option<DataFrame>,
    },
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

impl Strategy<'_> {
    /// Whether rows of an output that has some stay in it.
    fn keeps_rows(&self) -> bool {
        match self {
            Self::Rebuild => false,
            Self::Merge { existing, .. } => *existing,
            Self::Refresh(_) | Self::Lookback(_) | Self::Append(_) | Self::History { .. } => true,
        }
    }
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

/// What a model run did.
pub(super) struct Outcome {
    pub(super) written: Written,
    /// What the model has in quarantine, if it has checks for it.
    pub(super) quarantined: Option<Quarantined>,
    pub(super) left_out: Option<Found>,
}

pub(super) async fn write_model(ctx: &SessionContext, build: &Build) -> Result<Outcome> {
    let ReplaceRun {
        root,
        run_id,
        commits,
        stop,
        ..
    } = &build.replace;
    let mut aside = Aside::begin(ctx, &build.model, root, run_id, *stop);
    let mut left_out = LeftOut::default();
    match write_rows(ctx, build, &mut aside, &mut left_out).await {
        Ok(written) => {
            let output = Output::recorded(&build.model, &build.out, commits);
            let left_out = left_out.finish(ctx, &output, &aside).await?;
            let keeps_rows = !matches!(written, Written::Rebuilt(_));
            let quarantined = aside.settle(keeps_rows).await?;
            Ok(Outcome {
                written,
                quarantined,
                left_out,
            })
        }
        Err(e) => Err(aside.discard(e).await),
    }
}

async fn write_rows(
    ctx: &SessionContext,
    build: &Build,
    aside: &mut Aside<'_>,
    left_out: &mut LeftOut,
) -> Result<Written> {
    let Build {
        model,
        out,
        refresh,
        replace,
        finds_deleted,
        job,
        ..
    } = build;
    let ReplaceRun {
        root,
        run_id,
        commits,
        stop,
        ..
    } = replace;
    let mut write = OutputWrite::begin(ctx, model, out, root, run_id, Some(commits), *stop).await?;
    let df = match job {
        Some(job) => with_versions(model, ctx.read_table(job.rows().await?)?)?,
        None => vars::plan_model(ctx, model).await?,
    };
    check_columns(model, &df)?;
    check_bloom_columns(model, &df)?;
    check_parquet_columns(model, &df)?;
    if let Materialization::Incremental { updated_at } = &model.materialization {
        late::check(model, &df, updated_at)?;
    }

    let incremental = matches!(model.materialization, Materialization::Incremental { .. });
    let has_rows = incremental && write.output.has_rows(ctx).await?;
    let by_value = ByValue::of(ctx, &write.output, has_rows, refresh.now).await?;
    let df = match &by_value {
        Some(by_value) => by_value.stamp(df)?,
        None => df,
    };
    let full_refresh = refresh.full_refresh || refresh.restart;
    let plans = &refresh.plans;
    let strategy = strategy(model, has_rows, full_refresh);
    let mut df = df;
    if has_rows && strategy.keeps_rows() {
        if !model.keeps.is_empty() && !full_refresh {
            df = without_kept(ctx, &write.output, df).await?;
        }
        let (fitted, grown) = widen::fitted(ctx, &write.output, df).await?;
        df = fitted;
        if !grown.is_empty() {
            // In remote storage a run's name is in those of its files, and this is a write before
            // the one of the run.
            let own = new_run_id();
            let first = OutputWrite::begin(ctx, model, out, root, &own, Some(commits), *stop);
            widen::grow(ctx, &first.await?, &grown).await?;
            write = OutputWrite::begin(ctx, model, out, root, run_id, Some(commits), *stop).await?;
        }
    }
    let output = &write.output;
    match strategy {
        Strategy::Refresh(tiers) => {
            check_append_schema(ctx, output, &df).await?;
            refresh_partitions(ctx, df, &mut write, aside, tiers, refresh).await
        }
        Strategy::Lookback(days) => {
            check_append_schema(ctx, output, &df).await?;
            rewrite_window(ctx, df, &mut write, aside, days, plans).await
        }
        Strategy::Append(updated_at) => {
            let watermark = output.max_value(ctx, updated_at).await?;
            check_append_schema(ctx, output, &df).await?;
            let is_new = newer_than(updated_at, watermark.clone(), false);
            let select = df.clone();
            let df = left_out.newer(df, updated_at, watermark, false)?;
            let df = aside.split(df, None).await?;
            let mut rows = staged(&write, write.stage_append(df, plans).await).await?;
            let missing = left_out.missing(ctx, output, aside, select).await;
            let mut added = None;
            if let Some(missing) = staged(&write, missing).await? {
                let good = cache_rows(aside.split_more(missing)?, &Plans::default()).await;
                let good = staged(&write, good).await?;
                rows += staged(&write, write.stage_append(good.clone(), plans).await).await?;
                added = Some(good);
            }
            // With a day per run the SELECT doesn't read the rows of another day again.
            let written = match model.keeps_old_values() {
                true if write.has_staged().await? => Some(Some(write.staged().read(ctx).await?)),
                true => Some(None),
                false => None,
            };
            let again = Again {
                updated_at,
                is_new,
                written,
            };
            or_discard(&write, aside.keep_appended(again).await).await?;
            or_discard(&write, aside.put().await).await?;
            write.append().await?;
            Ok(Written::Appended { rows, added })
        }
        Strategy::Merge {
            updated_at,
            existing,
        } => {
            let merge = Merge {
                updated_at,
                by_value,
                existing,
                finds_deleted: *finds_deleted,
            };
            let Merged {
                rows,
                marks,
                deleted,
            } = merge.rows(ctx, output, df, plans, aside, left_out).await?;
            let (rows, erased) =
                replace_erased(ctx, rows, marks, &write, aside, has_rows, build).await?;
            match existing {
                true => Ok(Written::Merged {
                    rows,
                    erased,
                    deleted,
                }),
                false => Ok(Written::Rebuilt(rows)),
            }
        }
        Strategy::History { updated_at } => {
            let history = History {
                updated_at,
                by_value,
                existing: has_rows,
                refresh,
            };
            let versions = all_versions(ctx, output, df, history, aside, left_out);
            let (rows, marks) = versions.await?;
            let (rows, erased) =
                replace_erased(ctx, rows, marks, &write, aside, has_rows, build).await?;
            match has_rows {
                true => Ok(Written::Merged {
                    rows,
                    erased,
                    deleted: None,
                }),
                false => Ok(Written::Rebuilt(rows)),
            }
        }
        Strategy::Rebuild => {
            if let Some(setting) = date_setting(model) {
                // A check can take the rows without a date out.
                if !model.quarantine.has_not_null(&model.partition_by[0]) {
                    check_no_null_days(&df, model, setting).await?;
                }
            }
            let df = aside.split(df, None).await?;
            let rows = staged(&write, write.stage_whole(df, plans).await).await?;
            or_discard(&write, aside.keep_whole().await).await?;
            decide(ctx, &write, build).await?;
            or_discard(&write, aside.put().await).await?;
            let comparing = &build.comparing;
            comparing.compare(ctx, output, &write.staged()).await;
            put_in_place(&write, replace.keep).await?;
            match &model.refresh {
                Some(_) => first_refresh(ctx, rows, &write.current().await, refresh.now).await,
                None => Ok(Written::Rebuilt(rows)),
            }
        }
    }
}

/// The rows of `df` whose values in the columns of `keeps` aren't in the output yet.
async fn without_kept(
    ctx: &SessionContext,
    output: &Output<'_>,
    df: DataFrame,
) -> Result<DataFrame> {
    let name = &output.model.name;
    let columns: Vec<Expr> = output.model.keeps.iter().map(ident).collect();
    let rows = output.read(ctx).await?.select(columns.clone())?;
    let rows = rows.distinct()?.collect().await;
    let rows = rows.with_context(|| format!("reading the output of model '{name}'"))?;
    let mut values = HashSet::new();
    for batch in &rows {
        values.extend(kept(batch.columns())?);
    }
    Ok(df.filter(not_kept(columns, values))?)
}

/// What a step returned, such as the rows staged; one that failed leaves nothing behind.
async fn staged<T>(write: &OutputWrite<'_>, rows: Result<T>) -> Result<T> {
    let name = &write.output.model.name;
    or_discard(
        write,
        rows.with_context(|| format!("writing model '{name}'")),
    )
    .await
}

/// `result`, once nothing is staged any more if it is an error.
async fn or_discard<T>(write: &OutputWrite<'_>, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err(e) => Err(write.discard(e).await),
    }
}

/// Write `df`, the result of a merge, in place of the whole output, and erase what `marks` say
/// from the snapshots (`erase`). Returns the rows, and whether the output had any to erase.
async fn replace_erased(
    ctx: &SessionContext,
    df: DataFrame,
    marks: Option<Marks<'_>>,
    write: &OutputWrite<'_>,
    aside: &Aside<'_>,
    has_rows: bool,
    build: &Build,
) -> Result<(u64, bool)> {
    let Build {
        model,
        refresh,
        replace,
        ..
    } = build;
    let keys = match &marks {
        Some(marks) if has_rows => marks.check_output(ctx, &write.output, refresh).await?,
        _ => Some(0),
    };
    let mut all_keys = keys;
    if let Some(marks) = &marks {
        if let Some(rows) = aside.saved_rows().await? {
            all_keys = marks.and_keys_aside(ctx, &write.output, keys, rows).await?;
        }
    }
    let rows = staged(write, write.stage_whole(df, &refresh.plans).await).await?;
    decide(ctx, write, build).await?;
    or_discard(write, aside.put().await).await?;
    let Some(marks) = marks else {
        put_in_place(write, replace.keep).await?;
        return Ok((rows, false));
    };
    let deleted = marks.delete_snapshots(ctx, &replace.root).await;
    let snapshots = staged(write, deleted).await?;
    stop_at(replace.stop, Stop::AfterErase)?;
    let erased = keys != Some(0);
    put_in_place(write, if erased { 0 } else { replace.keep }).await?;
    if all_keys != Some(0) || snapshots > 0 {
        Events::of(ctx).send(Event::Erased {
            model: model.name.clone(),
            keys: all_keys,
            snapshots,
        });
    }
    Ok((rows, erased))
}

/// Test what is staged, if the model asks for it before anything is replaced.
async fn decide(ctx: &SessionContext, write: &OutputWrite<'_>, build: &Build) -> Result<()> {
    let Some(deciding) = &build.deciding else {
        return Ok(());
    };
    or_discard(write, deciding.check(ctx, write, build.replace.stop).await).await
}

async fn put_in_place(write: &OutputWrite<'_>, keep: u32) -> Result<()> {
    if let Err(e) = write.replace(keep).await {
        let name = &write.output.model.name;
        let e = e.context(format!("replacing the output of model '{name}'"));
        return Err(write.discard(e).await);
    }
    Ok(())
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
