//! Building the models of one stage: concurrently, each measured as it finishes.
//!
//! The models of a stage are tokio tasks on one `SessionContext`.

use crate::engine::cluster::{query_failure, Job};
use crate::engine::runner::partitions::RefreshRun;
use crate::engine::runner::write::{write_model, ReplaceRun, Written};
use crate::engine::runner::{record_built, record_failure, RunOptions};
use crate::events::event::{Event, Events};
use crate::events::outcomes::{ModelResult, ModelStats};
use crate::outputs::output::{register_view, Output};
use crate::outputs::remote_output::Commits;
use crate::project::config::MemoryLimit;
use crate::project::dag::Model;
use crate::project::output_paths::{pending_append, replaced_output, staging_output};
use crate::project::session::{model_context, name_limit};
use crate::storage::location::Location;
use anyhow::{bail, Result};
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::*;
use std::collections::{BTreeMap, HashMap};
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
    if root.local_path().is_some() {
        pending_append(root, name).remove(ctx).await?;
        replaced_output(root, name).remove(ctx).await?;
    }
    root.join(name).remove(ctx).await?;
    let file = root.join(&format!("{name}.parquet"));
    file.remove(ctx).await?;
    Ok(ModelStats {
        name: name.clone(),
        location: file.to_string(),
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

/// One model to build, and how.
pub(super) struct Build {
    pub(super) model: Model,
    pub(super) out: Location,
    pub(super) refresh: RefreshRun,
    pub(super) replace: ReplaceRun,
    /// Set when the model's query runs on the cluster.
    pub(super) job: Option<Job>,
}

/// One model that was built.
pub(super) struct Built {
    pub(super) stats: ModelStats,
    /// When each partition of a `refresh` model was last refreshed.
    pub(super) refreshed: BTreeMap<String, i64>,
    /// An incremental run that left the files of an existing output as they were.
    pub(super) unchanged: bool,
    /// The output still holds rows this run didn't compute again.
    pub(super) keeps_rows: bool,
}

/// Build one stage's models, at most `options.max_jobs()` at a time, and
/// register each output as it finishes. After a failure the models already
/// running finish, nothing new starts, and the first error is returned along
/// with the models that did build.
pub(super) async fn build_stage(
    ctx: &SessionContext,
    commits: &Commits,
    models: Vec<Build>,
    options: &RunOptions<'_>,
    run_limit: Option<&MemoryLimit>,
    records: &mut [ModelResult],
) -> (Vec<Built>, Option<anyhow::Error>) {
    // The most models that can use the run-wide pool at once.
    let sharing = models.iter().filter(|b| b.model.memory_limit.is_none());
    let sharing = sharing.count().min(options.max_jobs());
    let mut pending = models.into_iter();
    let mut running = JoinSet::new();
    // Each task's model and spawn time, to name a model whose task panicked.
    let mut spawned = HashMap::new();
    let mut done = Vec::new();
    let mut failure: Option<anyhow::Error> = None;
    loop {
        while failure.is_none() && running.len() < options.max_jobs() {
            let Some(build) = pending.next() else {
                break;
            };
            let ctx = ctx.clone();
            let run_limit = run_limit.cloned();
            let name = build.model.name.clone();
            options.events.send(Event::Building {
                model: name.clone(),
            });
            let handle = running.spawn(async move {
                let run_limit = run_limit.as_ref();
                let built = match model_context(&ctx, &build.model, run_limit, sharing) {
                    Ok(model_ctx) => build_model(&model_ctx, &build).await,
                    Err(e) => Err(e),
                };
                match built {
                    Ok(built) => Ok((build, built)),
                    Err(e) => Err(name_limit(e, &build.model, run_limit)),
                }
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
            Ok((build, built)) => {
                let Build {
                    model,
                    refresh,
                    out,
                    ..
                } = build;
                options.events.send(Event::Built(built.stats.clone()));
                for (label, plan) in &refresh.plans.take() {
                    let plan = DisplayableExecutionPlan::with_metrics(plan.as_ref());
                    options.events.send(Event::Analyzed {
                        model: model.name.clone(),
                        label: label.to_string(),
                        plan: plan.indent(true).to_string(),
                    });
                }
                record_built(records, &built.stats);
                let output = Output::recorded(&model, &out, commits).await;
                let registered = output.register(ctx, true).await;
                done.push(built);
                registered
            }
            Err(e) => Err(e),
        };
        if let Err(e) = finished {
            if let Some((name, since)) = origin {
                let took = Some(since.elapsed());
                record_failure(records, &options.events, &name, &e, took);
            }
            failure.get_or_insert(e);
        }
    }
    (done, failure)
}

/// Write one model and measure it.
async fn build_model(ctx: &SessionContext, build: &Build) -> Result<Built> {
    let t = Instant::now();
    let Build {
        model,
        out,
        refresh,
        replace,
        job,
    } = build;
    let write = || write_model(ctx, build);
    // The failure alone: its context repeats it.
    let lost = |e: &anyhow::Error| Some(format!("model '{}': {}", model.name, query_failure(e)?));
    let mut written = write().await;
    // Nothing is swapped in before the last row has arrived, and a write
    // starts by clearing its staging, so it can start over.
    if let Some(why) = written.as_ref().err().and_then(lost) {
        Events::of(ctx).send(Event::Retrying {
            model: model.name.clone(),
            why,
        });
        refresh.plans.take();
        written = write().await;
    }
    let written = written.map_err(|e| match lost(&e) {
        Some(why) => anyhow::anyhow!(why),
        None => e,
    })?;
    let output = Output::recorded(model, out, &replace.commits).await;
    let mut partitions_rewritten = None;
    let mut refresh_counts = None;
    let mut refreshed = BTreeMap::new();
    let mut unchanged = false;
    let mut keeps_rows = false;
    let (rows_written, total_rows) = match written {
        Written::Rebuilt(rows) => (rows, None),
        Written::Merged(rows) => {
            keeps_rows = true;
            (rows, None)
        }
        Written::Appended(rows) => {
            keeps_rows = true;
            unchanged = rows == 0;
            (rows, Some(output.count(ctx).await?))
        }
        Written::Rewrote {
            rows,
            rewrote,
            partitions,
            older,
        } => {
            unchanged = rewrote == 0;
            keeps_rows = older;
            partitions_rewritten = Some((rewrote, partitions));
            (rows, Some(rows_in(ctx, &output, partitions).await?))
        }
        Written::Refreshed {
            rows,
            checked,
            rewrote,
            partitions,
            refreshed: times,
            had_output,
            frozen,
        } => {
            keeps_rows = frozen;
            unchanged = had_output && rewrote == 0;
            refresh_counts = Some((checked, rewrote));
            refreshed = times;
            (rows, Some(rows_in(ctx, &output, partitions).await?))
        }
    };
    // A lookback run may have removed every partition, which leaves nothing.
    if total_rows.is_none() && !output.is_built(ctx).await? {
        bail!("model '{}' produced no output", model.name);
    }
    let bytes = output.size(ctx).await?;
    let stats = ModelStats {
        name: model.name.clone(),
        location: out.to_string(),
        rows_written,
        total_rows,
        bytes,
        elapsed: t.elapsed(),
        view: false,
        partitions: partitions_rewritten,
        refresh: refresh_counts,
        cluster: job.is_some(),
    };
    Ok(Built {
        stats,
        refreshed,
        unchanged,
        keeps_rows,
    })
}

/// Rows in an output of `partitions` partitions; one without any can't be read.
async fn rows_in(ctx: &SessionContext, output: &Output<'_>, partitions: u64) -> Result<u64> {
    match partitions {
        0 => Ok(0),
        _ => output.count(ctx).await,
    }
}
