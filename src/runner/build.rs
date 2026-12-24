//! Building the models of one stage: concurrently, each measured as it finishes.

use crate::cluster::{query_failure, Job};
use crate::config::MemoryLimit;
use crate::dag::Model;
use crate::location::Location;
use crate::output_paths::staging_output;
use crate::outputs::{count_rows, register_model, register_view, total_rows};
use crate::parquet_write::Blocks;
use crate::remote_output::{listed_objects, Commits};
use crate::report::ModelStats;
use crate::results::ModelResult;
use crate::runner::partitions::RefreshRun;
use crate::runner::write::{write_model, ReplaceRun, Written};
use crate::runner::{record_built, record_failure, RunOptions};
use crate::session::{model_context, name_limit};
use anyhow::{bail, Result};
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;
use tokio::task::JoinSet;

/// Register a view and remove what the model wrote before it became one.
/// Nothing is removed if the view does not plan.
pub(super) async fn build_view(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
) -> Result<ModelStats> {
    let t = Instant::now();
    register_view(ctx, model).await?;
    let name = &model.name;
    staging_output(root, name).remove(ctx).await?;
    root.join(name).remove(ctx).await?;
    let file = root.join(&format!("{name}.parquet"));
    file.remove(ctx).await?;
    Ok(ModelStats {
        name: name.clone(),
        location: file,
        rows_written: 0,
        total_rows: None,
        bytes: 0,
        elapsed: t.elapsed(),
        view: true,
        partitions: None,
        refresh: None,
        cluster: false,
    })
}

/// Build one stage's models, at most `options.max_jobs()` at a time, and
/// register each output as it finishes. After a failure the models already
/// running finish, nothing new starts, and the first error is returned along
/// with the stats of the models that did build and the refresh times of the
/// `refresh` models among them.
pub(super) async fn build_stage(
    ctx: &SessionContext,
    commits: &Commits,
    models: Vec<(Model, Location, RefreshRun, ReplaceRun, Option<Job>)>,
    options: &RunOptions<'_>,
    name_width: usize,
    run_limit: Option<&MemoryLimit>,
    records: &mut [ModelResult],
) -> (
    Vec<ModelStats>,
    BTreeMap<String, BTreeMap<String, i64>>,
    BTreeSet<String>,
    Option<anyhow::Error>,
) {
    // The most models that can use the run-wide pool at once.
    let sharing = models.iter().filter(|(m, ..)| m.memory_limit.is_none());
    let sharing = sharing.count().min(options.max_jobs());
    let mut pending = models.into_iter();
    let mut running = JoinSet::new();
    // Each task's model and spawn time, to name a model whose task panicked.
    let mut spawned = HashMap::new();
    let mut stats = Vec::new();
    let mut refreshed = BTreeMap::new();
    let mut unchanged = BTreeSet::new();
    let mut failure: Option<anyhow::Error> = None;
    loop {
        while failure.is_none() && running.len() < options.max_jobs() {
            let Some((model, out, refresh, replace, job)) = pending.next() else {
                break;
            };
            let ctx = ctx.clone();
            let full_refresh = options.full_refresh || refresh.restart;
            let run_limit = run_limit.cloned();
            let name = model.name.clone();
            let handle = running.spawn(async move {
                let built = match model_context(&ctx, &model, run_limit.as_ref(), sharing) {
                    Ok(model_ctx) => {
                        build_model(
                            &model_ctx,
                            model.clone(),
                            out,
                            full_refresh,
                            &refresh,
                            &replace,
                            job.as_ref(),
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
                built.map_err(|e| name_limit(e, &model, run_limit.as_ref()))
            });
            spawned.insert(handle.id(), (name, Instant::now()));
        }
        let Some(joined) = running.join_next_with_id().await else {
            break;
        };
        let (id, outcome) = match joined {
            Ok((id, result)) => (id, result),
            Err(e) => (
                e.id(),
                Err(anyhow::Error::new(e).context("a model task panicked")),
            ),
        };
        let origin = spawned.remove(&id);
        let finished = match outcome {
            Ok((model, model_stats, times, kept, blocks)) => {
                println!("{}", model_stats.line(name_width));
                for (label, plan) in &blocks {
                    println!(
                        "── analyze: {} · {label} ──\n{}",
                        model.name,
                        DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(true)
                    );
                }
                refreshed.insert(model.name.clone(), times);
                if kept {
                    unchanged.insert(model.name.clone());
                }
                record_built(records, &model_stats);
                let listed = commits.list(&model.name).await;
                let registered =
                    register_model(ctx, &model, &model_stats.location, true, listed.as_deref())
                        .await;
                stats.push(model_stats);
                registered
            }
            Err(e) => Err(e),
        };
        if let Err(e) = finished {
            if let Some((name, since)) = origin {
                record_failure(records, &name, &e, Some(since.elapsed()));
            }
            failure.get_or_insert(e);
        }
    }
    (stats, refreshed, unchanged, failure)
}

/// Write one model and measure it.
async fn build_model(
    ctx: &SessionContext,
    model: Model,
    out: Location,
    full_refresh: bool,
    refresh: &RefreshRun,
    replace: &ReplaceRun,
    job: Option<&Job>,
) -> Result<(Model, ModelStats, BTreeMap<String, i64>, bool, Blocks)> {
    let t = Instant::now();
    let write = || write_model(ctx, &model, &out, full_refresh, refresh, replace, job);
    // The failure alone: its context repeats it.
    let lost = |e: &anyhow::Error| Some(format!("model '{}': {}", model.name, query_failure(e)?));
    let mut written = write().await;
    // Nothing is swapped in before the last row has arrived, and a write
    // starts by clearing its staging, so it can start over.
    if let Some(why) = written.as_ref().err().and_then(lost) {
        eprintln!("{why}; trying once more");
        refresh.plans.take();
        written = write().await;
    }
    let written = written.map_err(|e| match lost(&e) {
        Some(why) => anyhow::anyhow!(why),
        None => e,
    })?;
    let listed = replace.commits.list(&model.name).await;
    let listed = listed.as_deref().filter(|_| model.writes_directory());
    let mut partitions_rewritten = None;
    let mut refresh_counts = None;
    let mut refreshed = BTreeMap::new();
    let mut unchanged = false;
    let (rows_written, total_rows) = match written {
        Written::Rebuilt(rows) => (rows, None),
        Written::Appended(rows) => (rows, Some(count_rows(ctx, &model, &out, listed).await?)),
        Written::Rewrote {
            rows,
            rewrote,
            partitions,
        } => {
            partitions_rewritten = Some((rewrote, partitions));
            (
                rows,
                Some(total_rows(ctx, &model, &out, listed, partitions).await?),
            )
        }
        Written::Refreshed {
            rows,
            checked,
            rewrote,
            partitions,
            refreshed: times,
            had_output,
        } => {
            unchanged = had_output && rewrote == 0;
            refresh_counts = Some((checked, rewrote));
            refreshed = times;
            (
                rows,
                Some(total_rows(ctx, &model, &out, listed, partitions).await?),
            )
        }
    };
    let (exists, bytes) = match listed {
        // A lookback run may have removed every partition, which leaves a
        // local directory but no object.
        Some(list) => {
            let objects = listed_objects(ctx, &out, list).await?;
            let bytes = objects.iter().map(|(_, meta)| meta.size).sum();
            (!objects.is_empty() || total_rows.is_some(), bytes)
        }
        None => (out.exists(ctx).await?, out.size(ctx).await?),
    };
    if !exists {
        bail!("model '{}' produced no output", model.name);
    }
    let model_stats = ModelStats {
        name: model.name.clone(),
        location: out.clone(),
        rows_written,
        total_rows,
        bytes,
        elapsed: t.elapsed(),
        view: false,
        partitions: partitions_rewritten,
        refresh: refresh_counts,
        cluster: job.is_some(),
    };
    Ok((
        model,
        model_stats,
        refreshed,
        unchanged,
        refresh.plans.take(),
    ))
}
