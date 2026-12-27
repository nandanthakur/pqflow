//! The stage loop. `Run::stage` shows the order that makes a crash safe.

use crate::engine::cluster::{self, Job};
use crate::engine::query::explain_model;
use crate::engine::runner::build::{build_stage, build_view, Build};
use crate::engine::runner::partitions::RefreshRun;
use crate::engine::runner::publishing::{
    is_published, publish_stage, published_watermark, ToPublish,
};
use crate::engine::runner::testing::{Gate, Outcome, Planned};
use crate::engine::runner::write::ReplaceRun;
use crate::engine::runner::{check_upstream_built, record_built, record_failure, RunOptions};
use crate::events::event::{Event, Events};
use crate::events::outcomes::{ModelResult, ModelStats, ModelStatus};
use crate::inputs::sources::{self, output_context, reads_of};
use crate::inputs::work::Work;
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::{register_view, Output};
use crate::outputs::remote_output::{stop_at, Commits, Stop};
use crate::outputs::snapshot;
use crate::outputs::state::{Inputs, Measured, StateFile};
use crate::project::dag::{reads, Model};
use crate::project::output_paths::output_root;
use crate::project::settings::Materialization;
use crate::storage::location::Location;
use crate::util::errors::{kind_of, ErrorKind, ResultExt};
use anyhow::{anyhow, Context, Result};
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// One `pqflow run`: what its stages share.
pub(super) struct Run<'a> {
    work: &'a Work<'a>,
    options: &'a RunOptions<'a>,
    records: &'a mut [ModelResult],
    ctx: SessionContext,
    root: Location,
    run_id: String,
    started: Instant,
    /// Unix seconds, read once per run.
    now: i64,
    /// The run state. The models that write a remote directory output save it themselves,
    /// through this.
    commits: Commits,
    /// The inputs of the models so far, as they were before their builds.
    measured: Measured,
    stats: Vec<ModelStats>,
    skipped: usize,
    /// The models with an output that were built, not skipped, in this run.
    rebuilt: BTreeSet<String>,
    /// The models with an output whose variable values changed since their
    /// last build, or that read one that did.
    values_changed: BTreeSet<String>,
    /// The skipped and unselected models whose outputs are not registered yet.
    /// Registering one reads the footer of each of its files, so it waits until
    /// something in this run reads the model (`register_read`).
    unread: BTreeSet<&'a str>,
    /// Unselected views that do not plan; an error only if a selected model reads one.
    broken_views: BTreeMap<String, anyhow::Error>,
    /// The models to publish once the tests that can hold them back have run.
    waiting: Vec<ToPublish<'a>>,
    /// Why each failed publish failed.
    unpublished: Vec<String>,
    /// Set by `--test`.
    gate: Option<Gate<'a>>,
}

/// What is left to do for a stage once its models are registered or skipped.
#[derive(Default)]
struct Stage<'a> {
    build: Vec<Build>,
    /// The inputs of each model in `build`, by name. Sources are measured
    /// before the build, so one changed while the model runs is seen as
    /// changed next time.
    inputs: BTreeMap<String, Inputs>,
    publish: Vec<ToPublish<'a>>,
}

impl<'a> Run<'a> {
    /// Open the sources the selected models read, and the run state. Nothing is
    /// written but the output directory.
    pub(super) async fn start(
        work: &'a Work<'a>,
        options: &'a RunOptions<'a>,
        records: &'a mut [ModelResult],
        gate: Option<Gate<'a>>,
    ) -> Result<Self> {
        let run_id = snapshot::new_run_id();
        let selected = || {
            work.dag()
                .models()
                .iter()
                .filter(|m| options.selects(&m.name))
        };
        options.events.send(Event::RunStarted {
            run_id: run_id.clone(),
            models: selected().map(|m| m.name.clone()).collect(),
        });
        let started = Instant::now();
        let now = options.now.unwrap_or_else(unix_now);
        let ctx = output_context(work, work.config().memory_limit.as_ref())?;
        options.events.attach(&ctx);
        // A view that is neither selected nor read by a selected model may not plan
        // without its sources; it is then one of `broken_views`.
        sources::open(&ctx, work, &reads_of(selected())).await?;

        let root = output_root(work)?;
        // A reset starts empty, but a remote state's version is still read, so the
        // first save replaces that object only if no other run changed it.
        let (state_file, state) = StateFile::open(&ctx, &root, !options.reset_state).await?;
        check_upstream_built(&ctx, work, &state, options).await?;
        if let Some(dir) = root.local_path() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("creating {}", dir.display()))
                .of_kind(ErrorKind::Storage)?;
        }
        // A reset has to write the state at least once.
        let commits = match options.reset_state {
            true => Commits::replacing(state_file, state),
            false => Commits::new(state_file, state),
        };
        commits.state().retain_models(work.dag());
        Ok(Self {
            work,
            options,
            records,
            ctx,
            root,
            run_id,
            started,
            now,
            commits,
            measured: Measured::default(),
            stats: Vec::new(),
            skipped: 0,
            rebuilt: BTreeSet::new(),
            values_changed: BTreeSet::new(),
            unread: BTreeSet::new(),
            broken_views: BTreeMap::new(),
            waiting: Vec::new(),
            unpublished: Vec::new(),
            gate,
        })
    }

    /// Run the models of one stage, which don't read each other.
    pub(super) async fn stage(&mut self, models: Vec<&'a Model>) -> Result<()> {
        let mut stage = self.prepare(&models).await?;
        let (has_builds, stop) = (!stage.build.is_empty(), self.options.stop);
        let stop_at = |at| {
            if has_builds {
                stop_at(stop, at)
            } else {
                Ok(())
            }
        };
        stop_at(Stop::BeforeBuild)?;
        self.forget_before_build(&stage).await?;
        stop_at(Stop::AfterForget)?;
        let failure = self.build(&mut stage).await;
        stop_at(Stop::AfterBuild)?;
        let mut saved = self.commits.save_if_changed(&self.ctx).await;
        stop_at(Stop::AfterSave)?;
        // After the save, so a test or a publish that is cut short never costs a build.
        if saved.is_ok() {
            let publishes = stage.publish.into_iter();
            self.waiting
                .extend(publishes.filter(|p| p.model.publish.is_some()));
            self.test(models).await;
            self.publish().await?;
            saved = self.commits.save_if_changed(&self.ctx).await;
        }
        match (failure, saved) {
            (Some(e), Ok(())) => Err(e),
            (Some(e), Err(save)) => {
                Err(e.context(format!("and could not save the run state: {save:#}")))
            }
            (None, saved) => saved,
        }
    }

    /// The error of a run that `e` ended, with what else went wrong before it.
    pub(super) fn stopped(mut self, e: anyhow::Error) -> anyhow::Error {
        for left in std::mem::take(&mut self.waiting) {
            self.not_published(left.model, "the run ended before its tests did");
        }
        let tests = self.gate.as_ref().and_then(Gate::failure);
        let earlier: Vec<String> = tests.into_iter().chain(self.unpublished).collect();
        match earlier.is_empty() {
            true => e,
            false => e.context(earlier.join("\n")),
        }
    }

    /// Report the end of the run. Fails when a test failed or a model was not published.
    pub(super) fn finish(mut self) -> Result<Vec<ModelStats>> {
        // Stats in run order, whatever order the models finished in.
        let order = |name: &str| self.work.dag().models().iter().position(|m| m.name == name);
        self.stats.sort_by_key(|s| order(&s.name));
        self.options.events.send(Event::RunFinished {
            built: self.stats.clone(),
            skipped: self.skipped,
            elapsed: self.started.elapsed(),
            tests: self.gate.as_ref().map(Gate::counts),
        });
        let mut problems: Vec<String> = self.gate.iter().filter_map(Gate::failure).collect();
        let kind = match problems.is_empty() {
            true => ErrorKind::Publish,
            false => ErrorKind::TestsFailed,
        };
        if !self.unpublished.is_empty() {
            problems.append(&mut self.unpublished);
            problems.push("the models are built; the next run publishes them again".to_string());
        }
        if !problems.is_empty() {
            return Err(kind.error(anyhow!(problems.join("\n"))));
        }
        Ok(self.stats)
    }

    /// Register the views and what they read, and collect what this stage builds.
    async fn prepare(&mut self, models: &[&'a Model]) -> Result<Stage<'a>> {
        let mut stage = Stage::default();
        let may_build = models.iter().copied().filter(|m| self.may_build(m));
        let may_build: Vec<&Model> = may_build.collect();
        (self.measured).add(&self.ctx, self.work, may_build).await;
        for &model in models {
            let selected = self.options.selects(&model.name);
            if selected && self.is_held(model) {
                continue;
            }
            let prepared = match (selected, model.has_output()) {
                (true, true) => self.prepare_output(model, &mut stage).await,
                (true, false) => self.prepare_view(model, &mut stage).await,
                (false, _) => self.register_unselected(model).await,
            };
            if let Err(e) = prepared {
                if selected {
                    record_failure(self.records, &self.options.events, &model.name, &e, None);
                }
                return Err(e);
            }
        }
        Ok(stage)
    }

    /// Whether `model` is one that is built, or skipped, for what it reads.
    fn may_build(&self, model: &Model) -> bool {
        let is_held = |gate: &Gate| gate.held(&model.name).is_some();
        self.options.selects(&model.name)
            && model.has_output()
            && !self.gate.as_ref().is_some_and(is_held)
    }

    /// Whether a failed test keeps `model` from being built. Reports it if it does.
    fn is_held(&mut self, model: &Model) -> bool {
        let Some(gate) = &mut self.gate else {
            return false;
        };
        let Some(why) = gate.held(&model.name).map(str::to_string) else {
            return false;
        };
        gate.not_built(&model.name);
        self.options.events.send(Event::NotBuilt {
            model: model.name.clone(),
            why: why.clone(),
        });
        if let Some(r) = self.records.iter_mut().find(|r| r.name == model.name) {
            r.error = Some(why);
            r.error_kind = Some(ErrorKind::TestsFailed);
        }
        true
    }

    async fn register_unselected(&mut self, model: &'a Model) -> Result<()> {
        if model.has_output() {
            self.unread.insert(&model.name);
            return Ok(());
        }
        self.register_read(model).await?;
        if let Err(e) = register_view(&self.ctx, model).await {
            self.broken_views.insert(model.name.clone(), e);
        }
        Ok(())
    }

    /// Register the `unread` outputs that `model` reads, through views too. What
    /// plans the model's SQL needs them.
    async fn register_read(&mut self, model: &Model) -> Result<()> {
        for table in reads(self.work.dag(), model).tables.into_values() {
            self.register(table).await?;
        }
        Ok(())
    }

    /// Register the output of `model` if it is one of `unread`.
    async fn register(&mut self, model: &Model) -> Result<()> {
        if self.unread.remove(model.name.as_str()) {
            let sorted = self.commits.state().built_as_defined(model);
            self.output(model)?.register(&self.ctx, sorted).await?;
        }
        Ok(())
    }

    /// The model's output as the stages so far have left it.
    fn output<'m>(&self, model: &'m Model) -> Result<Output<'m>> {
        Output::saved(self.work, &self.commits.state(), model)
    }

    async fn prepare_view(&mut self, model: &'a Model, stage: &mut Stage<'a>) -> Result<()> {
        self.check_views_read(model)?;
        self.register_read(model).await?;
        self.explain(model).await?;
        let stats = build_view(&self.ctx, &self.root, model).await?;
        self.options.events.send(Event::Built(stats.clone()));
        record_built(self.records, &stats);
        self.stats.push(stats);
        stage.publish.push(ToPublish {
            model,
            out: None,
            since: None,
        });
        Ok(())
    }

    /// Skip a table or incremental model that is up to date, or add it to `stage`.
    async fn prepare_output(&mut self, model: &'a Model, stage: &mut Stage<'a>) -> Result<()> {
        self.check_views_read(model)?;
        let output = self.output(model)?;
        let inputs = (self.measured).inputs(&self.ctx, self.work, model).await?;
        // An incremental model starts again when a variable it uses has a new value.
        let restart = self.note_changed_values(model) && is_incremental(model);
        if !restart && self.is_up_to_date(&inputs, &output).await? {
            self.skip(model);
            // State from before the SQL was kept learns it here.
            self.commits.state().record_sql(model);
            if model.publish.is_some() && !is_published(&self.ctx, &output, &self.commits).await {
                // A publish takes an output that is not registered for an empty one.
                self.register(model).await?;
                self.register_read(model).await?;
                stage.publish.push(ToPublish {
                    model,
                    out: Some(output.location),
                    since: None,
                });
            }
            return Ok(());
        }
        self.register_read(model).await?;
        self.explain(model).await?;
        let job = self.cluster_job(model).await?;
        let since = match self.options.full_refresh || restart {
            true => None,
            false => published_watermark(&self.ctx, &output, &self.commits).await?,
        };
        stage.inputs.insert(model.name.clone(), inputs);
        stage.publish.push(ToPublish {
            model,
            out: Some(output.location.clone()),
            since,
        });
        stage.build.push(Build {
            model: model.clone(),
            out: output.location,
            refresh: RefreshRun {
                now: self.now,
                include_frozen: self.options.include_frozen,
                full_refresh: self.options.full_refresh,
                last: self.commits.state().refreshed(model),
                plans: Plans::new(self.options.analyze),
                restart,
            },
            replace: ReplaceRun {
                root: self.root.clone(),
                run_id: self.run_id.clone(),
                keep: snapshot::keep(self.work.config(), model),
                commits: self.commits.clone(),
                stop: self.options.stop,
            },
            job,
        });
        Ok(())
    }

    fn check_views_read(&self, model: &Model) -> Result<()> {
        for dep in &model.deps {
            if let Some(e) = self.broken_views.get(dep) {
                let error = anyhow!("model '{}' reads view '{dep}': {e:#}", model.name);
                return Err(kind_of(e).unwrap_or(ErrorKind::Other).error(error));
            }
        }
        Ok(())
    }

    /// Whether a variable the model uses, or one that a model it reads uses,
    /// has another value than in the last build.
    fn note_changed_values(&mut self, model: &Model) -> bool {
        let changed =
            self.commits.state().vars_changed(model) || self.reads_any(model, &self.values_changed);
        if changed {
            self.values_changed.insert(model.name.clone());
        }
        changed
    }

    fn reads_any(&self, model: &Model, names: &BTreeSet<String>) -> bool {
        let read = reads(self.work.dag(), model).tables;
        read.keys().any(|t| names.contains(*t))
    }

    async fn is_up_to_date(&self, inputs: &Inputs, output: &Output<'_>) -> Result<bool> {
        let model = output.model;
        // `--full-refresh` asks for incremental models to restart.
        let restart = self.options.full_refresh && is_incremental(model);
        Ok(self.options.skip_up_to_date
            && !restart
            && !self.reads_any(model, &self.rebuilt)
            && self.commits.state().is_up_to_date(model, inputs)
            && output.is_built(&self.ctx).await?)
    }

    fn skip(&mut self, model: &'a Model) {
        self.options.events.send(Event::UpToDate {
            model: model.name.clone(),
        });
        self.unread.insert(&model.name);
        self.skipped += 1;
        if let Some(r) = self.records.iter_mut().find(|r| r.name == model.name) {
            r.status = ModelStatus::Skipped;
        }
    }

    async fn explain(&self, model: &Model) -> Result<()> {
        if self.options.explain {
            let plan = explain_model(&self.ctx, model).await?;
            self.options.events.send(Event::Planned {
                model: model.name.clone(),
                plan,
            });
        }
        Ok(())
    }

    /// The model's query on the cluster, if it runs there.
    async fn cluster_job(&self, model: &Model) -> Result<Option<Job>> {
        let (ctx, work) = (&self.ctx, self.work);
        let Some(place) = cluster::place(ctx, work, model).await? else {
            return Ok(None);
        };
        if self.options.explain {
            self.options.events.send(Event::Placed {
                model: model.name.clone(),
                on_cluster: place.on_cluster,
                why: place.why.to_string(),
            });
        }
        if !place.on_cluster {
            return Ok(None);
        }
        let state = self.commits.state().clone();
        Job::new(ctx, work, &state, model).await.map(Some)
    }

    /// Nothing renames a remote output into place atomically, so a run that
    /// dies mid-build must not leave an entry saying the model is up to date.
    async fn forget_before_build(&mut self, stage: &Stage<'_>) -> Result<()> {
        if self.root.local_path().is_some() || stage.build.is_empty() {
            return Ok(());
        }
        for name in stage.inputs.keys() {
            self.commits.state().forget(name);
        }
        // Saved even when nothing changed: a run that overlaps this one
        // fails here, before building, rather than after.
        self.commits.save(&self.ctx).await
    }

    /// Build the stage's models and note in the state which ones finished.
    /// Returns the first failure. Drops the models that did not build from
    /// what the stage publishes.
    async fn build(&mut self, stage: &mut Stage<'_>) -> Option<anyhow::Error> {
        let (built, failure) = build_stage(
            &self.ctx,
            &self.commits,
            std::mem::take(&mut stage.build),
            self.options,
            self.work.config().memory_limit.as_ref(),
            self.records,
        )
        .await;
        for model in built {
            let name = &model.stats.name;
            if let (Some(defined), Some(inputs)) =
                (self.work.dag().get(name), stage.inputs.remove(name))
            {
                let mut state = self.commits.state();
                state.record(defined, inputs, model.refreshed);
                let has_old_rows = model.keeps_rows && state.sql_changed(defined);
                // Recorded here, so a change is warned about once.
                state.record_sql(defined);
                drop(state);
                if has_old_rows {
                    warn_of_old_rows(&self.options.events, self.records, defined);
                }
                if self.values_changed.contains(name) {
                    self.mark_readers(name);
                }
            }
            // A model that changed nothing leaves its readers' inputs as they were.
            if !model.unchanged {
                self.rebuilt.insert(name.clone());
            }
            self.stats.push(model.stats);
        }
        // A model that did not finish loses its entry, so it is rebuilt next time.
        for name in stage.inputs.keys() {
            self.commits.state().forget(name);
            if let Some(gate) = &mut self.gate {
                gate.not_built(name);
            }
        }
        stage
            .publish
            .retain(|p| !stage.inputs.contains_key(&p.model.name));
        failure
    }

    /// Have the state remember that the models reading `name` need its new values too,
    /// for when they are not built in this run.
    fn mark_readers(&self, name: &str) {
        for model in self.work.dag().models() {
            if reads(self.work.dag(), model).tables.contains_key(name) {
                self.commits.state().mark_vars_changed(&model.name);
            }
        }
    }

    /// Run the tests that waited for `models`, one at a time: they share the memory
    /// limit of the run.
    async fn test(&mut self, models: Vec<&'a Model>) {
        let due = self.gate.as_mut().map(|g| g.due(models));
        for planned in due.into_iter().flatten() {
            let outcome = match self.run_test(&planned).await {
                Ok(outcome) => outcome,
                Err(e) => Outcome::CannotRun(format!("{e:#}")),
            };
            if let Some(gate) = &mut self.gate {
                gate.record(planned, outcome, self.records);
            }
        }
    }

    /// Open and register what the test reads, then run it.
    async fn run_test(&mut self, planned: &Planned<'a>) -> Result<Outcome> {
        let gate = self.gate.as_ref();
        if let Some(model) = gate.and_then(|g| g.first_not_built(&planned.reads)) {
            let why = format!("reads '{}', which was not built", model.name);
            return Ok(Outcome::Blocked(why));
        }
        for &model in &planned.reads {
            let unselected = model.has_output() && !self.options.selects(&model.name);
            if unselected && !self.output(model)?.is_built(&self.ctx).await? {
                return Ok(Outcome::Unbuilt(format!(
                    "reads '{}', which is not selected and has not been built",
                    model.name
                )));
            }
        }
        let tables = planned.test.tables();
        sources::open(&self.ctx, self.work, &tables).await?;
        for &model in &planned.reads {
            if model.has_output() {
                self.register(model).await?;
            } else if !self.ctx.table_exist(model.name.as_str())? {
                // Unselected, and it reads a source that only the test needs.
                register_view(&self.ctx, model).await?;
            }
        }
        let rows = planned.test.failing_rows(&self.ctx, self.work);
        Ok(Outcome::Rows(rows.await?))
    }

    /// Publish the models that no test which is still to run can hold back.
    async fn publish(&mut self) -> Result<()> {
        let gate = self.gate.as_ref();
        let (ready, waiting) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|p| gate.is_none_or(|g| g.is_settled(&p.model.name)));
        self.waiting = waiting;
        let models = self.without_held(ready);
        let some = !models.is_empty();
        let failures = publish_stage(
            self.work.root(),
            &self.ctx,
            models,
            &self.commits,
            self.records,
            &self.options.events,
        )
        .await;
        self.unpublished.extend(failures);
        match some {
            true => stop_at(self.options.stop, Stop::AfterPublish),
            false => Ok(()),
        }
    }

    fn without_held(&mut self, models: Vec<ToPublish<'a>>) -> Vec<ToPublish<'a>> {
        let mut free = Vec::new();
        for publish in models {
            let gate = self.gate.as_ref();
            let name = &publish.model.name;
            // One that failed its own tests has them as its error.
            let failed = gate.is_some_and(|g| g.failed_its_tests(name));
            match gate.and_then(|g| g.held(name)).map(str::to_string) {
                Some(why) if !failed => self.not_published(publish.model, &why),
                Some(_) => {}
                None => free.push(publish),
            }
        }
        free
    }

    fn not_published(&mut self, model: &Model, why: &str) {
        self.options.events.send(Event::NotPublished {
            model: model.name.clone(),
            why: why.to_string(),
        });
        let warning = format!("not published: {why}");
        if let Some(r) = self.records.iter_mut().find(|r| r.name == model.name) {
            r.warning = Some(match r.warning.take() {
                Some(earlier) => format!("{earlier}; {warning}"),
                None => warning,
            });
        }
    }
}

/// Say that `model` still has rows its SQL as it was before wrote.
fn warn_of_old_rows(events: &Events, records: &mut [ModelResult], model: &Model) {
    // `--full-refresh` leaves the frozen partitions of a `refresh` model alone.
    let (rows, flag) = match model.refresh {
        Some(_) => ("frozen partitions", "--include-frozen"),
        None => ("existing rows", "--full-refresh"),
    };
    let name = &model.name;
    let warning = format!(
        "the SQL of model '{name}' has changed, but its {rows} were written by the old SQL; \
         run `pqflow run --select {name} {flag}` to rebuild them"
    );
    events.warn(&warning);
    if let Some(r) = records.iter_mut().find(|r| r.name == *name) {
        r.warning = Some(warning);
    }
}

fn is_incremental(model: &Model) -> bool {
    matches!(model.materialization, Materialization::Incremental { .. })
}

fn unix_now() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
}
