//! Building models: several at a time, each measured when it is written.
//!
//! Each build is a tokio task on the run's `SessionContext`.

use crate::engine::cluster::{query_failure, Job};
use crate::engine::runner::deciding::Deciding;
use crate::engine::runner::left_out::Found;
use crate::engine::runner::partitions::RefreshRun;
use crate::engine::runner::untouched::Comparing;
use crate::engine::runner::write::{write_model, Outcome, ReplaceRun, Written};
use crate::events::event::{Event, Events};
use crate::events::outcomes::ModelStats;
use crate::outputs::output::{register_view, Output};
use crate::outputs::quarantine::Quarantined;
use crate::project::config::MemoryLimit;
use crate::project::dag::Model;
use crate::project::far_times;
use crate::project::output_paths::{
    pending_append, quarantine_file, replaced_output, staging_output,
};
use crate::project::session::{join_is_too_large, model_context, name_limit, sorting_joins};
use crate::storage::location::Location;
use crate::util::errors::connection_lost;
use anyhow::{bail, Result};
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use tokio::task::{Id, JoinError, JoinSet};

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
    quarantine_file(root, name).remove(ctx).await?;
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
    /// Whether to find out the keys of the rows that the run removes, for a publish.
    pub(super) finds_deleted: bool,
    /// With `replace = "after_tests"`, what the new output has to pass.
    pub(super) deciding: Option<Deciding>,
    /// The readers that may be skipped if the new output is the same to them.
    pub(super) comparing: Comparing,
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
    /// Whether `erase_when` erased keys that the output had.
    pub(super) erased: bool,
    /// With `finds_deleted`, the keys of the rows that the output had and no longer has.
    pub(super) deleted: Option<DataFrame>,
    /// The rows that an append added with the time of its newest row before.
    pub(super) added: Option<DataFrame>,
    /// `None` for a model without a check that puts rows there.
    pub(super) quarantined: Option<Quarantined>,
    pub(super) left_out: Option<Found>,
}

/// The models that are being built, each a task. Dropped, they stop.
#[derive(Default)]
pub(super) struct Builds {
    running: JoinSet<Result<(Build, Built)>>,
    /// Each task's model and when it started, to name a model whose task panicked.
    started: HashMap<Id, (String, Instant)>,
}

/// A build that ended.
pub(super) struct Ended {
    pub(super) name: String,
    pub(super) took: Duration,
    pub(super) outcome: Result<(Build, Built)>,
}

impl Builds {
    pub(super) fn len(&self) -> usize {
        self.running.len()
    }

    /// Start to build a model, in one part of `sharing` of the run-wide limit.
    pub(super) fn start(
        &mut self,
        ctx: &SessionContext,
        build: Build,
        run_limit: Option<&MemoryLimit>,
        sharing: usize,
    ) {
        let (ctx, run_limit) = (ctx.clone(), run_limit.cloned());
        let name = build.model.name.clone();
        let task = self.running.spawn(async move {
            let run_limit = run_limit.as_ref();
            let built = match model_context(&ctx, &build.model, run_limit, sharing) {
                Ok(model_ctx) => build_model(&model_ctx, &build).await,
                Err(e) => Err(e),
            };
            match built {
                Ok(built) => Ok((build, built)),
                Err(e) => {
                    let e = far_times::explained(e, &build.model.name);
                    Err(name_limit(e, &build.model, run_limit))
                }
            }
        });
        self.started.insert(task.id(), (name, Instant::now()));
    }

    /// Wait for a build to end. `None` if there is none.
    pub(super) async fn next(&mut self) -> Option<Ended> {
        let joined = self.running.join_next_with_id().await?;
        self.ended(joined)
    }

    /// A build that has ended already.
    pub(super) fn try_next(&mut self) -> Option<Ended> {
        let joined = self.running.try_join_next_with_id()?;
        self.ended(joined)
    }

    fn ended(
        &mut self,
        joined: std::result::Result<(Id, Result<(Build, Built)>), JoinError>,
    ) -> Option<Ended> {
        let (id, outcome) = match joined {
            Ok((id, outcome)) => (id, outcome),
            Err(e) => (
                e.id(),
                Err(anyhow::Error::new(e).context("a model task panicked")),
            ),
        };
        let (name, since) = self.started.remove(&id)?;
        Some(Ended {
            name,
            took: since.elapsed(),
            outcome,
        })
    }

    /// Stop them, and wait until they have.
    pub(super) async fn stop(&mut self) {
        self.running.shutdown().await;
    }
}

/// Say that a model was built, and with `--analyze` how.
pub(super) fn report_built(events: &Events, build: &Build, built: &Built) {
    events.send(Event::Built(built.stats.clone()));
    for (label, plan) in &build.refresh.plans.take() {
        let plan = DisplayableExecutionPlan::with_metrics(plan.as_ref());
        events.send(Event::Analyzed {
            model: build.model.name.clone(),
            label: label.to_string(),
            plan: plan.indent(true).to_string(),
        });
    }
}

/// The pauses before a model whose database hung up is built again. Long enough together for a
/// server that restarts.
const PAUSES: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(4),
    Duration::from_secs(10),
];

/// Why building a model again may help, and the pause before each further try.
fn worth_another_try(e: &anyhow::Error) -> Option<(String, &'static [Duration])> {
    match connection_lost(e) {
        Some(lost) => Some((lost.to_string(), &PAUSES)),
        None => Some((query_failure(e)?.to_string(), &[Duration::ZERO])),
    }
}

/// Write one model, again when that may help.
async fn write_with_retries(ctx: &SessionContext, build: &Build) -> Result<Outcome> {
    let mut ctx = ctx.clone();
    let mut sorts_joins = false;
    let mut tries = 0;
    // Nothing is swapped in before the last row has arrived, and a write
    // starts by clearing its staging, so it can start over.
    loop {
        let e = match write_model(&ctx, build).await {
            Ok(outcome) => return Ok(outcome),
            Err(e) => e,
        };
        if join_is_too_large(&e) && !sorts_joins {
            sorts_joins = true;
            ctx = sorting_joins(&ctx);
            Events::of(&ctx).send(Event::Retrying {
                model: build.model.name.clone(),
                why: format!(
                    "model '{}': a join needs more than the memory_limit, so it now sorts both sides",
                    build.model.name
                ),
            });
            build.refresh.plans.take();
            continue;
        }
        let Some((why, pauses)) = worth_another_try(&e) else {
            return Err(e);
        };
        // The failure alone: its context repeats it.
        let why = format!("model '{}': {why}", build.model.name);
        let Some(pause) = pauses.get(tries) else {
            bail!(why);
        };
        tries += 1;
        Events::of(&ctx).send(Event::Retrying {
            model: build.model.name.clone(),
            why,
        });
        build.refresh.plans.take();
        tokio::time::sleep(*pause).await;
    }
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
        ..
    } = build;
    let outcome = write_with_retries(ctx, build).await?;
    let Outcome {
        written,
        quarantined,
        left_out,
    } = outcome;
    let output = Output::recorded(model, out, &replace.commits);
    let mut partitions_rewritten = None;
    let mut refresh_counts = None;
    let mut refreshed = BTreeMap::new();
    let mut unchanged = false;
    let mut keeps_rows = false;
    let mut erased = false;
    let mut deleted = None;
    let mut added = None;
    let (rows_written, total_rows) = match written {
        Written::Rebuilt(rows) => (rows, None),
        Written::Merged {
            rows,
            erased: has_erased,
            deleted: keys,
        } => {
            erased = has_erased;
            deleted = keys;
            // `--full-refresh` leaves a history only the rows that the source can't give again.
            keeps_rows = !refresh.full_refresh;
            (rows, None)
        }
        Written::Appended {
            rows,
            added: at_newest,
        } => {
            added = at_newest;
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
        erased,
        deleted,
        added,
        quarantined,
        left_out,
    })
}

/// Rows in an output of `partitions` partitions; one without any can't be read.
async fn rows_in(ctx: &SessionContext, output: &Output<'_>, partitions: u64) -> Result<u64> {
    match partitions {
        0 => Ok(0),
        _ => output.count(ctx).await,
    }
}
