//! Running models: the options, what is checked before anything is written, and the
//! record of each model's outcome. `run_loop` is the loop over the models; preparing,
//! building, writing and publishing are in the other submodules.
//!
//! `run_checked` has the order of the checks: each fails before any output is touched.
//!
//! `query` and `render_dag` are re-exported for `tests/`; code in `src/` imports them
//! from their own modules.

mod apart;
mod bad_rows;
mod build;
mod by_value;
mod deciding;
mod dry_run;
mod due;
mod erase;
mod failures;
mod full_refresh;
mod history;
mod history_columns;
mod late;
mod left_out;
mod max_deleted;
mod merge;
mod out_of_date;
mod partitions;
mod prepare;
mod publishing;
pub(crate) mod renamed;
mod run_loop;
mod schedule;
mod testing;
mod together;
mod untouched;
mod up_to_date;
mod write;

pub use crate::engine::runner::dry_run::plan;

pub use crate::engine::query::{context_with_models, context_with_models_for, explain, query};
pub use crate::project::dag::render_dag;

use crate::engine::cluster;
use crate::engine::publish;
use crate::engine::runner::left_out::Found;
use crate::engine::runner::run_loop::Run;
use crate::engine::runner::testing::Gate;
use crate::events::event::{Event, Events};
use crate::events::outcomes::{ModelResult, ModelStats, ModelStatus, TestResult};
use crate::inputs::sources::source_locations;
use crate::inputs::work::Work;
use crate::outputs::output::Output;
use crate::outputs::output_lock::with_lock;
use crate::outputs::published_keys::published_dir;
use crate::outputs::quarantine::Quarantined;
use crate::outputs::remote_output::Stop;
use crate::outputs::snapshot;
use crate::outputs::state::State;
use crate::project::dag::{Dag, Model};
use crate::project::loaded::Loaded;
use crate::project::output_paths::{
    output_root, pending_append, quarantine_dir, replaced_output, staging_output,
};
use crate::project::selector::Selector;
use crate::project::vars;
use crate::storage::location::Location;
use crate::util::errors::{kind_of, ErrorKind, ResultExt};
use anyhow::{bail, Result};
use datafusion::prelude::*;
use std::collections::BTreeSet;
use std::time::Duration;

/// Run the models in `selected` (all of them when `None`) in DAG order.
/// Unselected models are not rebuilt, but their existing outputs are
/// registered so selected models can read them.
#[derive(Debug, Default, Clone)]
pub struct RunOptions<'a> {
    /// Models to run; all of them when `None`.
    pub selected: Option<&'a BTreeSet<String>>,
    /// What picked them, for a message that suggests another one.
    pub selector: Option<&'a Selector>,
    /// Rebuild incremental models from scratch instead of appending, except those that set
    /// `full_refresh = false`.
    pub full_refresh: bool,
    /// Report each model's physical plan before running it.
    pub explain: bool,
    /// Report what the columns of each model are made of (`Event::Traced`).
    pub trace: bool,
    /// Most models to build at the same time; 0 means one per CPU.
    pub jobs: usize,
    /// Skip a selected model whose definition and inputs match its last build.
    pub skip_up_to_date: bool,
    /// Ignore the saved run state and replace it with this run's.
    pub reset_state: bool,
    /// Rebuild the frozen partitions of `refresh` models too.
    pub include_frozen: bool,
    /// The time `refresh` models use, in unix seconds; the system clock when `None`.
    pub now: Option<i64>,
    /// Report each built model's executed plan with its metrics after it writes.
    pub analyze: bool,
    /// Run the tests of the selected models and of the sources that they read, and neither
    /// publish nor build on a model that fails one, nor on such a source.
    pub test: bool,
    /// After a failure, still build the models that don't read what failed.
    pub keep_going: bool,
    /// Publish nothing. What is built waits for a run without this.
    pub no_publish: bool,
    /// How long to wait for another command that has the output directory.
    pub wait: Option<Duration>,
    /// What is told of the run while it goes on.
    pub events: Events,
    /// Fail at this point, for tests that look at the outputs as a crash there would
    /// leave them. Not reachable from the config, the command line or the environment.
    #[doc(hidden)]
    pub stop: Option<Stop>,
}

impl RunOptions<'_> {
    fn selects(&self, name: &str) -> bool {
        self.selected.is_none_or(|s| s.contains(name))
    }

    /// Whether an incremental `model` starts again because of `--full-refresh`.
    fn refreshes(&self, model: &Model) -> bool {
        self.full_refresh && model.full_refresh
    }

    fn max_jobs(&self) -> usize {
        match self.jobs {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            n => n,
        }
    }
}

pub async fn run(work: &Work<'_>, selected: Option<&BTreeSet<String>>) -> Result<Vec<ModelStats>> {
    let options = RunOptions {
        selected,
        ..RunOptions::default()
    };
    run_with(work, &options).await
}

/// Refuse to run when `output_dir`, or anything a run writes or removes for
/// any model (both output layouts, the staging paths and the snapshots), overlaps a source.
/// Compares paths only; nothing is read, created or deleted. Every model path
/// lies under `output_dir`, so the models are checked first to name the more
/// specific one; `output_dir` is reported when only it overlaps.
fn check_outputs_apart_from_sources(loaded: &Loaded) -> Result<()> {
    let root = output_root(loaded)?;
    let mut targets = Vec::new();
    for model in loaded.dag().models() {
        let name = &model.name;
        let paths = [
            ("output", root.join(&format!("{name}.parquet"))),
            ("output", root.join(name)),
            ("staging", staging_output(&root, name)),
            ("staging", pending_append(&root, name)),
            ("staging", replaced_output(&root, name)),
        ];
        for (kind, path) in paths {
            targets.push((format!("model '{name}' {kind}"), path));
        }
    }
    targets.extend(snapshot::guarded_paths(
        &root,
        loaded.dag().models().iter().map(|m| m.name.as_str()),
    ));
    targets.push((
        "the keys of published rows".to_string(),
        published_dir(&root),
    ));
    targets.push(("the rows in quarantine".to_string(), quarantine_dir(&root)));
    targets.push(("output_dir".to_string(), root));
    // Resolved once each: there are many pairs.
    let resolved: Vec<Location> = targets.iter().map(|(_, t)| t.resolved()).collect();
    for (name, source) in source_locations(loaded)? {
        let place = source.resolved();
        if let Some(i) = resolved.iter().position(|target| place.meets(target)) {
            let (what, target) = &targets[i];
            if loaded.config().sources[name].connector().is_some() {
                bail!(
                    "source '{name}' overlaps {what} ({target}): \
                     change output_dir or the connection; nothing was written"
                );
            }
            bail!(
                "source '{name}' ({source}) overlaps {what} ({target}): \
                 change output_dir or the source path; nothing was written"
            );
        }
    }
    Ok(())
}

/// Run the selected models in DAG order and return the stats of each that was built.
pub async fn run_with(work: &Work<'_>, options: &RunOptions<'_>) -> Result<Vec<ModelStats>> {
    run_recorded(work, options, &mut Vec::new(), &mut Vec::new()).await
}

/// `run_with`, also recording each selected model's outcome in `records`, in
/// run order, and that of each test in `tests`, whether the run succeeds or fails.
pub async fn run_recorded(
    work: &Work<'_>,
    options: &RunOptions<'_>,
    records: &mut Vec<ModelResult>,
    tests: &mut Vec<TestResult>,
) -> Result<Vec<ModelStats>> {
    records.clear();
    tests.clear();
    records.extend(
        work.dag()
            .models()
            .iter()
            .filter(|m| options.selects(&m.name))
            .map(|m| ModelResult::not_run(&m.name)),
    );
    run_checked(work, options, records, tests).await
}

fn record_failure(
    records: &mut [ModelResult],
    events: &Events,
    name: &str,
    error: &anyhow::Error,
    elapsed: Option<Duration>,
) {
    let (text, kind) = (
        format!("{error:#}"),
        kind_of(error).unwrap_or(ErrorKind::Other),
    );
    events.send(Event::ModelFailed {
        model: name.to_string(),
        error: text.clone(),
        kind,
    });
    if let Some(r) = records.iter_mut().find(|r| r.name == name) {
        *r = ModelResult {
            status: ModelStatus::Failed,
            elapsed_ms: elapsed.map(millis),
            error: Some(text),
            error_kind: Some(kind),
            warning: r.warning.take(),
            why: std::mem::take(&mut r.why),
            ..ModelResult::not_run(name)
        };
    }
}

fn record_built(records: &mut [ModelResult], stats: &ModelStats) {
    if let Some(r) = records.iter_mut().find(|r| r.name == stats.name) {
        *r = ModelResult {
            status: ModelStatus::Built,
            rows: (!stats.view).then(|| stats.total_rows.unwrap_or(stats.rows_written)),
            bytes: (!stats.view).then_some(stats.bytes),
            elapsed_ms: Some(millis(stats.elapsed)),
            warning: r.warning.take(),
            why: std::mem::take(&mut r.why),
            ..ModelResult::not_run(&stats.name)
        };
    }
}

/// Tell how many rows of a model are in quarantine, if it has a check that puts them there.
fn record_quarantined(
    records: &mut [ModelResult],
    events: &Events,
    name: &str,
    quarantined: Option<Quarantined>,
) {
    let Some(Quarantined { rows, checks }) = quarantined else {
        return;
    };
    if let Some(r) = records.iter_mut().find(|r| r.name == name) {
        r.quarantined = Some(rows);
    }
    events.send(Event::Quarantined {
        model: name.to_string(),
        rows,
        checks,
    });
}

/// Tell how many rows a build left out.
fn record_left_out(
    records: &mut [ModelResult],
    events: &Events,
    name: &str,
    left_out: Option<Found>,
) {
    if let Some(r) = records.iter_mut().find(|r| r.name == name) {
        r.rows_left_out = Some(left_out.as_ref().map_or(0, |found| found.rows));
    }
    let Some(Found { rows, warning }) = left_out else {
        return;
    };
    events.warn(&warning);
    events.send(Event::LeftOut {
        model: name.to_string(),
        rows,
    });
    add_warning(records, name, warning);
}

/// Record a warning about a model, after those that it has.
fn add_warning(records: &mut [ModelResult], name: &str, warning: String) {
    if let Some(r) = records.iter_mut().find(|r| r.name == name) {
        r.warning = Some(match r.warning.take() {
            Some(earlier) => format!("{earlier}; {warning}"),
            None => warning,
        });
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn check_project(loaded: &Loaded, options: &RunOptions<'_>) -> Result<()> {
    // With `--defer` no name picked the models.
    if loaded.elsewhere().is_empty() {
        full_refresh::check(loaded.dag(), options)?;
    }
    cluster::check_supported(loaded.config())?;
    check_outputs_apart_from_sources(loaded).of_kind(ErrorKind::InvalidProject)
}

/// Check what only matters for the models that run.
fn check_selected(loaded: &Loaded, options: &RunOptions<'_>) -> Result<()> {
    let models = loaded.dag().models().iter();
    let selected: Vec<&Model> = models.filter(|m| options.selects(&m.name)).collect();
    for model in &selected {
        vars::check(loaded.dag(), model)?;
    }
    match options.no_publish {
        true => Ok(()),
        false => publish::check(selected.into_iter()),
    }
}

async fn run_checked(
    work: &Work<'_>,
    options: &RunOptions<'_>,
    records: &mut [ModelResult],
    tests: &mut Vec<TestResult>,
) -> Result<Vec<ModelStats>> {
    check_project(work, options)?;
    let root = output_root(work)?;
    // On the heap: every caller up to `watch` holds this future, and by value it takes more
    // than 100 KB of the stack in each of them, which overflows the 2 MB of a thread.
    let run = Box::pin(run_locked(work, options, records, tests));
    with_lock(work, &root, &options.events, options.wait, run).await
}

async fn run_locked(
    work: &Work<'_>,
    options: &RunOptions<'_>,
    records: &mut [ModelResult],
    tests: &mut Vec<TestResult>,
) -> Result<Vec<ModelStats>> {
    check_selected(work, options)?;
    let gate = match options.test {
        true => Some(Gate::new(work, options, tests)?),
        false => None,
    };
    Run::open(work, options, records, gate).await?.run().await
}

/// Fail before running anything if a selected model reads a model that will
/// not run and has no output yet.
async fn check_upstream_built(
    ctx: &SessionContext,
    loaded: &Loaded,
    state: &State,
    options: &RunOptions<'_>,
) -> Result<()> {
    for model in loaded
        .dag()
        .models()
        .iter()
        .filter(|m| options.selects(&m.name))
    {
        for dep in model.deps.iter().filter(|d| !options.selects(d)) {
            let mut built = loaded.dag().get(dep).is_some();
            // A view is built when every table behind it is.
            for table in tables_behind(loaded.dag(), dep).filter(|t| !options.selects(&t.name)) {
                let output = Output::saved(loaded, state, table)?;
                built &= output.is_built(ctx).await?;
            }
            if !built {
                bail!(
                    "model '{}' reads '{dep}', which is not selected and has not been built; \
                     try --select {}",
                    model.name,
                    loaded.dag().with_inputs_of(&model.name, options.selector)
                );
            }
        }
    }
    Ok(())
}

/// The models with an output that `name` reads: itself, or for a view the
/// tables and incremental models behind it, through other views.
fn tables_behind<'a>(dag: &'a Dag, name: &str) -> impl Iterator<Item = &'a Model> {
    let mut found = Vec::new();
    let mut seen = BTreeSet::new();
    let mut todo = vec![name.to_string()];
    while let Some(next) = todo.pop() {
        let Some(model) = dag.get(&next).filter(|_| seen.insert(next.clone())) else {
            continue;
        };
        if model.has_output() {
            found.push(model);
        } else {
            todo.extend(model.deps.iter().cloned());
        }
    }
    found.into_iter()
}
