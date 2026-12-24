//! Running models: stage by stage, skipping what is up to date, saving the run state
//! and publishing. Building and writing one model is in the submodules.

mod build;
mod merge;
mod partitions;
mod write;

pub use crate::dag::render_dag;
pub use crate::query::{context_with_models, context_with_models_for, explain, query};

use crate::cluster::{self, Job};
use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::location::Location;
use crate::lock;
use crate::output_paths::{model_output, output_root, staging_output};
use crate::outputs::{has_data, max_value, register_model, register_view};
use crate::parquet_write::Plans;
use crate::publish;
use crate::query::explain_model;
use crate::remote_output::{Commits, Stop};
use crate::report::{skipped_line, summary, ModelStats};
use crate::results::{ModelResult, ModelStatus};
use crate::runner::build::{build_stage, build_view};
use crate::runner::partitions::RefreshRun;
use crate::runner::write::ReplaceRun;
use crate::settings::Materialization;
use crate::sheet_source;
use crate::snapshot;
use crate::sources::{limited_context, source_locations};
use crate::state::{self, Inputs, State, StateFile};
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Run the models in `selected` (all of them when `None`) in DAG order.
/// Unselected models are not rebuilt, but their existing outputs are
/// registered so selected models can read them.
#[derive(Debug, Default, Clone, Copy)]
pub struct RunOptions<'a> {
    /// Models to run; all of them when `None`.
    pub selected: Option<&'a BTreeSet<String>>,
    /// Rebuild incremental models from scratch instead of appending.
    pub full_refresh: bool,
    /// Print each model's physical plan before running it.
    pub explain: bool,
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
    /// Print each built model's executed plan with its metrics after it writes.
    pub analyze: bool,
    /// Fail a write to a remote directory output at this point, for tests that
    /// look at the store as a crash there would leave it. Not reachable from
    /// the config, the command line or the environment.
    #[doc(hidden)]
    pub stop: Option<Stop>,
}

impl RunOptions<'_> {
    fn max_jobs(&self) -> usize {
        match self.jobs {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            n => n,
        }
    }
}

pub async fn run(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    selected: Option<&BTreeSet<String>>,
) -> Result<Vec<ModelStats>> {
    let options = RunOptions {
        selected,
        ..RunOptions::default()
    };
    run_with(project, cfg, dag, &options).await
}

/// Refuse to run when `output_dir`, or anything a run writes or removes for
/// any model (both output layouts, the staging path and the snapshots), overlaps a source.
/// Compares paths only; nothing is read, created or deleted. Every model path
/// lies under `output_dir`, so the models are checked first to name the more
/// specific one; `output_dir` is reported when only it overlaps.
fn check_outputs_apart_from_sources(project: &Path, cfg: &Config, dag: &Dag) -> Result<()> {
    let root = output_root(project, cfg)?;
    let mut targets = Vec::new();
    for model in dag.models() {
        let name = &model.name;
        let paths = [
            ("output", root.join(&format!("{name}.parquet"))),
            ("output", root.join(name)),
            ("staging", staging_output(&root, name)),
        ];
        for (kind, path) in paths {
            targets.push((format!("model '{name}' {kind}"), path));
        }
    }
    targets.extend(snapshot::guarded_paths(
        &root,
        dag.models().iter().map(|m| m.name.as_str()),
    ));
    targets.push(("output_dir".to_string(), root));
    for (name, source) in source_locations(project, cfg)? {
        if let Some((what, target)) = targets.iter().find(|(_, t)| source.overlaps(t)) {
            if cfg.sources[name].database.is_some() {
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

/// Run the selected models in DAG order, printing a line per model as it
/// finishes and a summary at the end. Returns the per-model stats.
pub async fn run_with(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
) -> Result<Vec<ModelStats>> {
    run_recorded(project, cfg, dag, options, &mut Vec::new()).await
}

/// `run_with`, also recording each selected model's outcome in `records`, in
/// run order, whether the run succeeds or fails.
pub async fn run_recorded(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
    records: &mut Vec<ModelResult>,
) -> Result<Vec<ModelStats>> {
    records.clear();
    records.extend(
        dag.models()
            .iter()
            .filter(|m| options.selected.is_none_or(|s| s.contains(&m.name)))
            .map(|m| ModelResult::not_run(&m.name)),
    );
    // The model whose step is running, for an error that returns from the stage loop.
    let mut current = None;
    let result = run_stages(project, cfg, dag, options, records, &mut current).await;
    if let (Err(e), Some(name)) = (&result, current) {
        record_failure(records, &name, e, None);
    }
    result
}

fn record_failure(
    records: &mut [ModelResult],
    name: &str,
    error: &anyhow::Error,
    elapsed: Option<Duration>,
) {
    if let Some(r) = records.iter_mut().find(|r| r.name == name) {
        *r = ModelResult {
            status: ModelStatus::Failed,
            elapsed_ms: elapsed.map(millis),
            error: Some(format!("{error:#}")),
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
            ..ModelResult::not_run(&stats.name)
        };
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

async fn run_stages(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    options: &RunOptions<'_>,
    records: &mut [ModelResult],
    current: &mut Option<String>,
) -> Result<Vec<ModelStats>> {
    cluster::check_supported(cfg)?;
    check_outputs_apart_from_sources(project, cfg, dag)?;
    let _lock = lock::acquire(&output_root(project, cfg)?).await?;
    let is_selected = |name: &str| options.selected.is_none_or(|s| s.contains(name));
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        vars::check(dag, model)?;
    }
    snapshot::check_run_local(
        cfg,
        &output_root(project, cfg)?,
        dag.models().iter().filter(|m| is_selected(&m.name)),
    )?;
    publish::check_supported(dag.models().iter().filter(|m| is_selected(&m.name)))?;
    let run_id = snapshot::new_run_id();
    println!("run id: {run_id}");
    let started = Instant::now();
    let now = options.now.unwrap_or_else(|| {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
    });
    let ctx = limited_context(project, cfg, cfg.memory_limit.as_ref()).await?;
    // Views are planned whether or not they are selected.
    let reads = sheet_source::reads_of(
        dag.models()
            .iter()
            .filter(|m| is_selected(&m.name) || !m.has_output()),
    );
    sheet_source::register_needed(&ctx, cfg, dag, &reads).await?;
    let name_width = dag
        .models()
        .iter()
        .filter(|m| is_selected(&m.name))
        .map(|m| m.name.len())
        .max()
        .unwrap_or(0);

    let root = output_root(project, cfg)?;
    // A reset starts empty, but a remote state's version is still read, so the
    // first save replaces that object only if no other run changed it.
    let (state_file, mut state) = StateFile::open(&ctx, &root, !options.reset_state).await?;
    check_upstream_built(&ctx, project, cfg, dag, &state, &is_selected).await?;
    if let Some(dir) = root.local_path() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    // The models of a stage that write a remote directory output save the
    // state themselves, through this.
    let commits = Commits::new(state_file, state.clone());
    // What the file holds, once known; a reset has to write it at least once.
    let mut saved = (!options.reset_state).then(|| state.clone());
    state.retain_models(dag);
    let mut stats = Vec::new();
    let mut skipped = 0;
    let mut measured: BTreeMap<String, Inputs> = BTreeMap::new();
    // The models with an output that were built, not skipped, in this run.
    let mut rebuilt = BTreeSet::new();
    // The models with an output whose variable values changed since their
    // last build, or that read one that did.
    let mut values_changed = BTreeSet::new();
    // Unselected views that do not plan; an error only if a selected model reads one.
    let mut broken_views = BTreeMap::new();
    let mut unpublished = Vec::new();
    for stage in dag.stages() {
        let mut to_build = Vec::new();
        let mut to_publish = Vec::new();
        for model in stage {
            *current = is_selected(&model.name).then(|| model.name.clone());
            if is_selected(&model.name) {
                if let Some((dep, e)) = model
                    .deps
                    .iter()
                    .find_map(|d| broken_views.get(d).map(|e| (d, e)))
                {
                    bail!("model '{}' reads view '{dep}': {e:#}", model.name);
                }
            }
            if !model.has_output() {
                if !is_selected(&model.name) {
                    if let Err(e) = register_view(&ctx, model).await {
                        broken_views.insert(model.name.clone(), e);
                    }
                    continue;
                }
                if options.explain {
                    let plan = explain_model(&ctx, model).await?;
                    println!("── plan: {} ──\n{plan}", model.name);
                }
                let view_stats = build_view(&ctx, &root, model).await?;
                println!("{}", view_stats.line(name_width));
                record_built(records, &view_stats);
                stats.push(view_stats);
                to_publish.push((model, None, None));
                continue;
            }
            let out = model_output(project, cfg, model)?;
            if is_selected(&model.name) {
                // Sources are measured before the build, so one changed while
                // the model runs is seen as changed next time.
                let inputs = state::measure(&ctx, project, cfg, dag, model).await?;
                let upstream_rebuilt = state::reads(dag, model)
                    .tables
                    .keys()
                    .any(|t| rebuilt.contains(*t));
                // `--full-refresh` asks for incremental models to restart.
                let incremental =
                    matches!(model.materialization, Materialization::Incremental { .. });
                let changed = state.vars_changed(model)
                    || state::reads(dag, model)
                        .tables
                        .keys()
                        .any(|t| values_changed.contains(*t));
                if changed {
                    values_changed.insert(model.name.clone());
                }
                let restart_models = changed && incremental;
                let restart = (options.full_refresh || changed) && incremental;
                if options.skip_up_to_date
                    && !restart
                    && !upstream_rebuilt
                    && state.is_up_to_date(model, &inputs)
                    && out.exists(&ctx).await?
                {
                    println!("{}", skipped_line(&model.name, name_width));
                    let listed = state.output_list(&model.name);
                    register_model(&ctx, model, &out, true, listed).await?;
                    skipped += 1;
                    if let Some(r) = records.iter_mut().find(|r| r.name == model.name) {
                        r.status = ModelStatus::Skipped;
                    }
                    to_publish.push((model, Some(out), None));
                    continue;
                }
                if options.explain {
                    let plan = explain_model(&ctx, model).await?;
                    println!("── plan: {} ──\n{plan}", model.name);
                }
                let place = cluster::place(&ctx, project, cfg, dag, model).await?;
                if let (true, Some(place)) = (options.explain, &place) {
                    let side = if place.on_cluster {
                        "on the cluster"
                    } else {
                        "here"
                    };
                    println!("{} runs {side}: {}", model.name, place.why);
                }
                let job = match place {
                    Some(place) if place.on_cluster => {
                        Some(Job::new(&ctx, project, cfg, dag, &state, model).await?)
                    }
                    _ => None,
                };
                measured.insert(model.name.clone(), inputs);
                let since = match options.full_refresh || restart_models {
                    true => None,
                    false => published_watermark(&ctx, model, &out, &state).await?,
                };
                to_publish.push((model, Some(out.clone()), since));
                let last = state.refreshed(model);
                let refresh = RefreshRun {
                    now,
                    include_frozen: options.include_frozen,
                    full_refresh: options.full_refresh,
                    last,
                    plans: Plans::new(options.analyze),
                    restart: restart_models,
                };
                let replace = ReplaceRun {
                    root: root.clone(),
                    run_id: run_id.clone(),
                    keep: snapshot::keep(cfg, model),
                    commits: commits.clone(),
                    stop: options.stop,
                };
                to_build.push((model.clone(), out, refresh, replace, job));
            } else if out.exists(&ctx).await? {
                // Unselected: read its existing output.
                let sorted = state.built_as_defined(model);
                let listed = state.output_list(&model.name);
                register_model(&ctx, model, &out, sorted, listed).await?;
            }
        }
        *current = None;
        let names: Vec<String> = to_build.iter().map(|(m, ..)| m.name.clone()).collect();
        // Nothing renames a remote output into place atomically, so a run that
        // dies mid-build must not leave an entry saying the model is up to date.
        if root.local_path().is_none() && !names.is_empty() {
            for name in &names {
                state.forget(name);
            }
            // Saved even when nothing changed: a run that overlaps this one
            // fails here, before building, rather than after.
            commits.save(&ctx, &state).await?;
            saved = Some(state.clone());
        }
        commits.begin_stage(&state).await;
        let (built, mut refreshed, unchanged, failure) = build_stage(
            &ctx,
            &commits,
            to_build,
            options,
            name_width,
            cfg.memory_limit.as_ref(),
            records,
        )
        .await;
        commits.end_stage(&mut state).await;
        // A model that did not finish loses its entry, so it is rebuilt next time.
        for model in names.iter().filter_map(|n| dag.get(n)) {
            match (
                built.iter().any(|s| s.name == model.name),
                measured.remove(&model.name),
            ) {
                (true, Some(inputs)) => {
                    let times = refreshed.remove(&model.name).unwrap_or_default();
                    state.record(model, inputs, times);
                }
                _ => state.forget(&model.name),
            }
        }
        // A refresh model that rewrote nothing leaves its readers' inputs as they were.
        rebuilt.extend(
            built
                .iter()
                .filter(|s| !unchanged.contains(&s.name))
                .map(|s| s.name.clone()),
        );
        stats.extend(built);
        let result = if saved.as_ref() != Some(&state) {
            commits
                .save(&ctx, &state)
                .await
                .map(|()| saved = Some(state.clone()))
        } else {
            Ok(())
        };
        // After the save, so a publish that is cut short never costs a build.
        let result = match result {
            Ok(()) => {
                to_publish.retain(|(m, ..)| {
                    !names.contains(&m.name) || stats.iter().any(|s| s.name == m.name)
                });
                unpublished
                    .extend(publish_stage(&ctx, to_publish, &mut state, records, name_width).await);
                match saved.as_ref() == Some(&state) {
                    true => Ok(()),
                    false => commits
                        .save(&ctx, &state)
                        .await
                        .map(|()| saved = Some(state.clone())),
                }
            }
            failed => failed,
        };
        // Said here too: a failed build ends the run before the summary.
        let failure = failure.map(|e| match unpublished.is_empty() {
            true => e,
            false => e.context(unpublished.join("\n")),
        });
        match (failure, result) {
            (Some(e), Ok(())) => return Err(e),
            (Some(e), Err(save)) => {
                return Err(e.context(format!("and could not save the run state: {save:#}")))
            }
            (None, result) => result?,
        }
    }
    // Stats in run order, whatever order the models finished in.
    let order = |name: &str| dag.models().iter().position(|m| m.name == name);
    stats.sort_by_key(|s| order(&s.name));
    println!("{}", summary(&stats, skipped, started.elapsed()));
    if !unpublished.is_empty() {
        bail!(
            "{}\nthe models are built; the next run publishes them again",
            unpublished.join("\n")
        );
    }
    Ok(stats)
}

/// The watermark of an output a merge is about to update, when that output is
/// what the model's table holds: the table then only needs the rows from it on.
async fn published_watermark(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    state: &State,
) -> Result<Option<ScalarValue>> {
    let (Some(publish), Materialization::Incremental { updated_at }) =
        (&model.publish, &model.materialization)
    else {
        return Ok(None);
    };
    let listed = state.output_list(&model.name);
    if model.unique_key.is_empty() || !has_data(ctx, out, listed).await? {
        return Ok(None);
    }
    let current = state::output_id(ctx, out).await;
    if !current.is_some_and(|id| state.is_published(&model.name, &publish.record(model, id))) {
        return Ok(None);
    }
    max_value(ctx, model, out, updated_at, listed)
        .await
        .map(Some)
}

/// Publish the stage's models whose table does not hold their current output,
/// each with its output and the watermark its changed rows start at. A failure is returned
/// as text and stops nothing: the output is good and other models may read it.
async fn publish_stage(
    ctx: &SessionContext,
    models: Vec<(&Model, Option<Location>, Option<ScalarValue>)>,
    state: &mut State,
    records: &mut [ModelResult],
    name_width: usize,
) -> Vec<String> {
    let mut failures = Vec::new();
    for (model, out, since) in models {
        let Some(publish) = &model.publish else {
            continue;
        };
        let name = &model.name;
        // A view has no output to compare, so it is published every time.
        let record = match &out {
            Some(out) => state::output_id(ctx, out)
                .await
                .map(|id| publish.record(model, id)),
            None => None,
        };
        if record.as_ref().is_some_and(|r| state.is_published(name, r)) {
            continue;
        }
        match publish::publish(ctx, model, publish, since.as_ref(), name_width).await {
            Ok(line) => {
                println!("{line}");
                if let Some(record) = record {
                    state.record_published(name, record);
                }
            }
            Err(e) => {
                let error = format!("{e:#}");
                if let Some(r) = records.iter_mut().find(|r| r.name == *name) {
                    // Rows and size stay: the model was built.
                    r.status = ModelStatus::Failed;
                    r.error = Some(error.clone());
                }
                failures.push(error);
            }
        }
    }
    failures
}

/// Fail before running anything if a selected model reads a model that will
/// not run and has no output yet.
async fn check_upstream_built(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    state: &State,
    is_selected: &impl Fn(&str) -> bool,
) -> Result<()> {
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        for dep in model.deps.iter().filter(|d| !is_selected(d)) {
            let mut built = dag.get(dep).is_some();
            // A view is built when every table behind it is.
            for table in tables_behind(dag, dep).filter(|t| !is_selected(&t.name)) {
                let out = model_output(project, cfg, table)?;
                built &= if table.writes_directory() {
                    has_data(ctx, &out, state.output_list(&table.name)).await?
                } else {
                    out.exists(ctx).await?
                };
            }
            if !built {
                bail!(
                    "model '{}' reads '{dep}', which is not selected and has not been built; \
                     try --select +{}",
                    model.name,
                    model.name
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
