//! The loop of a run: a model starts as soon as what it reads is done, not when all that
//! come before it are.
//!
//! A crash at any point leaves nothing that the next run doesn't repair, because this holds
//! for each model:
//!
//! 1. Its inputs are measured before its build starts (`prepare`). One that changes during
//!    the build is seen as changed next time.
//! 2. In a remote `output_dir`, where nothing can be put in place in one step, the saved
//!    state no longer has it when its output is touched (`take_ready`).
//! 3. What reads it starts after its result is in the state (`built`).
//! 4. With `--test`, what reads it starts only after its tests, and so does its publish
//!    (`testing`). A model with `replace = "after_tests"` is itself replaced after them
//!    (`deciding`).
//! 5. Its bad rows are in quarantine before its output changes (`outputs/quarantine`).
//! 6. The state is saved by one task at a time, as it is by then (`Commits`).
//!
//! A local state is saved after each result. Saving a remote one is a request, so results
//! wait for the next models to start, or for the end of a stage: a run that is killed before
//! that builds these models again, and no reader sees anything wrong.
//!
//! All but the builds runs in this one task. It hands out the slots of `--jobs`: first to
//! models that are prepared, then to a test, then to a publish, one of each at a time, and
//! then to the models that are ready by then, all at once. With `-j 1` that is one stage
//! after the other.

use crate::engine::runner::build::{report_built, Build, Builds, Built, Ended};
use crate::engine::runner::deciding::is_rejected;
use crate::engine::runner::due;
use crate::engine::runner::failures::Failures;
use crate::engine::runner::prepare::Starting;
use crate::engine::runner::publishing::{
    needs_all_after_erasing, publish_failed, publish_models, Published, ToPublish,
};
use crate::engine::runner::schedule::Schedule;
use crate::engine::runner::testing::{Gate, Outcome, Planned};
use crate::engine::runner::untouched::Untouched;
use crate::engine::runner::up_to_date::open_sources;
use crate::engine::runner::{
    add_warning, apart, check_upstream_built, record_built, record_failure, record_left_out,
    record_quarantined, RunOptions,
};
use crate::events::event::Event;
use crate::events::outcomes::{ModelResult, ModelStats};
use crate::inputs::sources::{self, output_context};
use crate::inputs::work::Work;
use crate::outputs::output::{register_view, Output};
use crate::outputs::remote_output::{stop_at, Commits, Stop};
use crate::outputs::snapshot;
use crate::outputs::state::{Measured, StateFile};
use crate::project::dag::{clock, reads, Model};
use crate::project::output_paths::output_root;
use crate::project::session::sharing_context;
use crate::storage::known_columns;
use crate::storage::location::Location;
use crate::util::clock::Clock;
use crate::util::errors::{kind_of, ErrorKind, ResultExt};
use crate::util::time::date;
use anyhow::{anyhow, Context, Result};
use datafusion::prelude::*;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// One `pqflow run`.
pub(super) struct Run<'a> {
    pub(super) work: &'a Work<'a>,
    pub(super) options: &'a RunOptions<'a>,
    pub(super) records: &'a mut [ModelResult],
    pub(super) ctx: SessionContext,
    pub(super) root: Location,
    pub(super) run_id: String,
    pub(super) started: Instant,
    /// Unix seconds, read once per run.
    pub(super) now: i64,
    /// The run state. The models that write a remote directory output save it themselves,
    /// through this.
    pub(super) commits: Commits,
    /// The sources that models have been built from so far, as they were before that.
    pub(super) measured: Measured,
    /// The models that are skipped whatever the run does; not all of their sources are open.
    pub(super) up_to_date: BTreeSet<&'a str>,
    pub(super) stats: Vec<ModelStats>,
    pub(super) skipped: usize,
    /// The models with an output that were built, not skipped, in this run.
    pub(super) rebuilt: BTreeSet<String>,
    pub(super) untouched: Untouched,
    /// The models with an output whose variable values changed since their
    /// last build, or that read one that did.
    pub(super) values_changed: BTreeSet<String>,
    /// The skipped and unselected models whose outputs are not registered yet.
    /// Registering one reads the footer of each of its files, so it waits until
    /// something in this run reads the model (`register_read`).
    pub(super) unread: BTreeSet<&'a str>,
    /// Unselected views that do not plan; an error only if a selected model reads one.
    pub(super) broken_views: BTreeMap<String, anyhow::Error>,
    pub(super) schedule: Schedule<'a>,
    /// Prepared, and waiting for a slot.
    pending: VecDeque<Build>,
    /// The models in `pending` and `builds`.
    building: BTreeMap<String, Starting<'a>>,
    builds: Builds,
    /// The test and the publish that run. They can't be shared between threads, so an async
    /// method takes `&mut self`, or a caller could not spawn a run.
    others: FuturesUnordered<BoxFuture<'a, Done<'a>>>,
    is_testing: bool,
    is_publishing: bool,
    /// The saved state doesn't have the latest result.
    has_unsaved_build: bool,
    /// What failed so far with `--keep-going`.
    pub(super) failures: Failures<'a>,
    /// The first failure that stops the run. Nothing starts after it but the tests and
    /// publishes of what is built.
    failure: Option<anyhow::Error>,
    /// The state could not be saved. Nothing at all starts after it.
    save_failure: Option<anyhow::Error>,
    /// The models to publish once the tests that can hold them back have run.
    pub(super) waiting: Vec<ToPublish<'a>>,
    /// The models of this run that failed, or that `--keep-going` left out because of one.
    pub(super) unbuilt: BTreeSet<&'a str>,
    /// Why each failed publish failed.
    unpublished: Vec<String>,
    /// Set by `--test`.
    pub(super) gate: Option<Gate<'a>>,
}

enum Done<'a> {
    Built(Box<Ended>),
    Tested(Planned<'a>, Outcome),
    Published(Vec<Published<'a>>),
}

impl<'a> Run<'a> {
    /// Open the run state, and the sources of the selected models that it doesn't say are up to
    /// date. Nothing is written but the output directory.
    pub(super) async fn open(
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
        known_columns::attach(&ctx, output_root(work)?);
        let root = output_root(work)?;
        // A reset starts empty, but a remote state's version is still read, so the
        // first save replaces that object only if no other run changed it.
        let (state_file, mut state) = StateFile::open(&ctx, &root, !options.reset_state).await?;
        apart::check(&ctx, work, &mut state).await?;
        let due = due::decide(&ctx, work, options, &state, now).await;
        let up_to_date = due::report(&due, records, &options.events);
        let failures = open_sources(&ctx, work, options, &up_to_date).await?;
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
            up_to_date,
            stats: Vec::new(),
            skipped: 0,
            rebuilt: BTreeSet::new(),
            untouched: Untouched::default(),
            values_changed: BTreeSet::new(),
            unread: BTreeSet::new(),
            broken_views: BTreeMap::new(),
            schedule: Schedule::new(work.dag()),
            pending: VecDeque::new(),
            building: BTreeMap::new(),
            builds: Builds::default(),
            others: FuturesUnordered::new(),
            is_testing: false,
            is_publishing: false,
            has_unsaved_build: false,
            failures,
            failure: None,
            save_failure: None,
            waiting: Vec::new(),
            unbuilt: BTreeSet::new(),
            unpublished: Vec::new(),
            gate,
        })
    }

    /// Run the models, and return the stats of each that was built.
    pub(super) async fn run(mut self) -> Result<Vec<ModelStats>> {
        let stopped = self.run_models().await.err();
        // Only a test's stop leaves some.
        self.builds.stop().await;
        let why = match self.save_failure {
            Some(_) => "the run state could not be saved",
            None => "the run ended before its tests did",
        };
        let failure = stopped.or_else(|| self.failure.take());
        match (failure, self.save_failure.take()) {
            (None, None) => self.finish(),
            (Some(e), None) | (None, Some(e)) => Err(self.stopped(e, why)),
            (Some(e), Some(save)) => {
                let e = e.context(format!("and could not save the run state: {save:#}"));
                Err(self.stopped(e, why))
            }
        }
    }

    /// Fails only where a test stops the run.
    async fn run_models(&mut self) -> Result<()> {
        loop {
            self.fill_slots().await?;
            let Some(done) = self.next().await else {
                break;
            };
            match done {
                Done::Built(ended) => self.built(*ended).await?,
                Done::Tested(planned, outcome) => {
                    self.is_testing = false;
                    self.record_test(planned, outcome).await;
                }
                Done::Published(published) => {
                    self.is_publishing = false;
                    self.published(published).await?;
                }
            }
        }
        if self.save_failure.is_none() {
            self.save_if_changed().await?;
        }
        Ok(())
    }

    /// Wait for something to end. `None` if nothing runs.
    async fn next(&mut self) -> Option<Done<'a>> {
        tokio::select! {
            Some(ended) = self.builds.next() => Some(Done::Built(Box::new(ended))),
            Some(done) = self.others.next() => Some(done),
            else => None,
        }
    }

    /// Start what can start. Fails only where a test stops the run.
    async fn fill_slots(&mut self) -> Result<()> {
        while self.builds.len() + self.others.len() < self.options.max_jobs() {
            if let Some(build) = self.pending.pop_front() {
                self.start_build(build);
                continue;
            }
            if self.save_failure.is_some() {
                break;
            }
            if self.start_test().await || self.start_publish() {
                continue;
            }
            if self.failure.is_some() || !self.take_ready().await? {
                break;
            }
        }
        Ok(())
    }

    /// Prepare the models that are ready. Says whether there were any.
    async fn take_ready(&mut self) -> Result<bool> {
        let gate = self.gate.as_ref();
        let may_start = |m: &Model, stage| gate.is_none_or(|g| g.may_start(&m.name, stage));
        let models = self.schedule.take_ready(may_start);
        if models.is_empty() {
            return Ok(false);
        }
        let batch = match self.prepare(&models).await {
            Ok(batch) => batch,
            Err(e) => {
                self.failed(e);
                return Ok(true);
            }
        };
        let has_builds = !batch.build.is_empty();
        if has_builds {
            stop_at(self.options.stop, Stop::BeforeBuild)?;
        }
        self.pending.extend(batch.build);
        self.building.extend(batch.starting);
        self.wait_to_publish(batch.publish);
        if has_builds {
            self.forget_before_build().await?;
        }
        let mut is_stage_done = false;
        for model in models {
            if !self.building.contains_key(&model.name) {
                is_stage_done |= self.finish_model(model);
            }
        }
        self.save_results(is_stage_done).await?;
        Ok(true)
    }

    /// Nothing renames a remote output into place atomically, so a run that
    /// dies mid-build must not leave an entry saying the model is up to date. Nor may it leave a
    /// sample that doesn't say that it is one.
    async fn forget_before_build(&mut self) -> Result<()> {
        if !self.is_local() || self.work.sample().is_some() {
            for build in &self.pending {
                self.commits.state().forget(&build.model.name);
            }
            // Saved even when nothing changed: a run that overlaps this one
            // fails here, before building, rather than after.
            let saved = self.commits.save(&self.ctx).await;
            self.saved(saved)?;
        }
        stop_at(self.options.stop, Stop::AfterForget)
    }

    fn is_local(&self) -> bool {
        self.root.local_path().is_some()
    }

    fn start_build(&mut self, build: Build) {
        self.options.events.send(Event::Building {
            model: build.model.name.clone(),
            reads: build.model.reads(),
        });
        let sharing = self.sharing(Some(&build.model));
        let run_limit = self.work.config().memory_limit.as_ref();
        self.builds.start(&self.ctx, build, run_limit, sharing);
    }

    /// The most queries that can ever use the run's memory limit at the same time as a
    /// build of `model`, or as a test or publish if it is `None`; itself included.
    fn sharing(&self, model: Option<&Model>) -> usize {
        if self.work.config().memory_limit.is_none() {
            return 1;
        }
        let uses_it =
            |m: &Model| self.options.selects(&m.name) && m.has_output() && m.memory_limit.is_none();
        let builds = self.schedule.most_beside(model, uses_it);
        let others = match model {
            Some(_) => usize::from(self.has_tests()) + usize::from(self.publishes_view()),
            None => usize::from(self.has_tests() && self.publishes_view()),
        };
        (1 + builds + others).min(self.options.max_jobs())
    }

    fn has_tests(&self) -> bool {
        self.gate.as_ref().is_some_and(Gate::has_open)
    }

    /// Whether the run publishes a view, which is computed for it. A table is only read.
    fn publishes_view(&self) -> bool {
        let mut models = self.work.dag().models().iter();
        models.any(|m| m.publish.is_some() && !m.has_output() && self.options.selects(&m.name))
    }

    /// The context for a query beside the builds.
    fn context_beside(&self) -> SessionContext {
        let limit = self.work.config().memory_limit.as_ref();
        sharing_context(&self.ctx, limit, self.sharing(None))
    }

    /// Take the result of a build, and of those that have ended by now, then save them.
    async fn built(&mut self, ended: Ended) -> Result<()> {
        let mut is_stage_done = self.take_result(ended).await;
        while let Some(ended) = self.builds.try_next() {
            is_stage_done |= self.take_result(ended).await;
        }
        stop_at(self.options.stop, Stop::AfterBuild)?;
        self.save_results(is_stage_done).await
    }

    /// Note what came of a build. Says whether its stage is done.
    async fn take_result(&mut self, ended: Ended) -> bool {
        let Ended {
            name,
            took,
            outcome,
        } = ended;
        let Some(mut starting) = self.building.remove(&name) else {
            return false;
        };
        let model = starting.model;
        let (is_built, failure) = match outcome {
            Ok((build, mut built)) => {
                // Without the keys that it asked for, a publish would keep their rows.
                let deleted = built.deleted.take();
                let added = built.added.take();
                let is_known = (deleted.is_some() || !build.finds_deleted)
                    && !(built.erased && needs_all_after_erasing(model));
                let since = starting.publish.since.take().filter(|_| is_known);
                starting.publish.since = since.map(|since| since.with(deleted, added));
                let events = &self.options.events;
                report_built(events, &build, &built);
                record_built(self.records, &built.stats);
                record_quarantined(self.records, events, &name, built.quarantined.take());
                record_left_out(self.records, events, &name, built.left_out.take());
                self.record_state(&starting, &built);
                self.decided(&starting, false);
                // A model that changed nothing leaves its readers' inputs as they were.
                if !built.unchanged {
                    self.rebuilt.insert(name.clone());
                }
                self.stats.push(built.stats);
                let output = Output::recorded(model, &build.out, &self.commits);
                (true, output.register(&self.ctx, true).await.err())
            }
            Err(e) if is_rejected(&e) => {
                self.decided(&starting, true);
                (false, None)
            }
            Err(e) => (false, Some(e)),
        };
        if let Some(e) = failure {
            record_failure(self.records, &self.options.events, &name, &e, Some(took));
            match self.options.keep_going {
                true => self.failures.add_model(model, &e),
                false => self.failed(e),
            }
        }
        if !is_built {
            return self.not_built(model);
        }
        self.wait_to_publish(vec![starting.publish]);
        self.finish_model(model)
    }

    /// Have the state say that a model is built.
    fn record_state(&mut self, starting: &Starting<'a>, built: &Built) {
        let model = starting.model;
        let mut state = self.commits.state();
        state.record(model, starting.inputs.clone(), built.refreshed.clone());
        if clock(self.work.dag(), model) == Some(Clock::Day) {
            // The day the run began: one that goes past midnight builds the model once more.
            state.record_day(&model.name, date(self.now));
        }
        let has_old_rows = built.keeps_rows && state.sql_changed(model);
        // Recorded here, so a change is warned about once.
        state.record_definition(self.work.dag(), model);
        drop(state);
        self.note_untouched(starting);
        self.has_unsaved_build = true;
        let old_rows = has_old_rows.then(|| old_rows(model));
        let warnings = [old_rows, starting.about_values.clone()];
        for warning in warnings.into_iter().flatten() {
            self.options.events.warn(&warning);
            add_warning(self.records, &model.name, warning);
        }
        if self.values_changed.contains(&model.name) {
            self.mark_readers(&model.name);
        }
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

    /// A model that did not finish loses its entry, so it is rebuilt next time.
    fn not_built(&mut self, model: &'a Model) -> bool {
        self.commits.state().forget(&model.name);
        self.unbuilt.insert(&model.name);
        if let Some(gate) = &mut self.gate {
            gate.not_built(&model.name);
        }
        self.finish_model(model)
    }

    /// Note that nothing more happens to `model` but its tests and its publish. Says
    /// whether its stage is done.
    fn finish_model(&mut self, model: &'a Model) -> bool {
        if let Some(gate) = &mut self.gate {
            gate.finish(model);
        }
        self.schedule.finish(model)
    }

    /// Keep the first failure, and start none of the models that wait for a slot.
    fn failed(&mut self, e: anyhow::Error) {
        self.failure.get_or_insert(e);
        self.drop_pending();
    }

    fn drop_pending(&mut self) {
        for build in std::mem::take(&mut self.pending) {
            if let Some(starting) = self.building.remove(&build.model.name) {
                self.not_built(starting.model);
            }
        }
    }

    /// Save what is new, unless it can wait: a remote state is only saved here when a
    /// stage is done.
    async fn save_results(&mut self, is_stage_done: bool) -> Result<()> {
        if self.save_failure.is_some() || !(self.is_local() || is_stage_done) {
            return Ok(());
        }
        self.save_if_changed().await
    }

    async fn save_if_changed(&mut self) -> Result<()> {
        let saved = self.commits.save_if_changed(&self.ctx).await;
        self.saved(saved)
    }

    /// Go on after a save, or stop starting anything if it failed. Fails only where a test
    /// stops the run.
    fn saved(&mut self, saved: Result<()>) -> Result<()> {
        if let Err(e) = saved {
            self.save_failure = Some(e);
            self.drop_pending();
            return Ok(());
        }
        match std::mem::take(&mut self.has_unsaved_build) {
            true => stop_at(self.options.stop, Stop::AfterSave),
            false => Ok(()),
        }
    }

    /// Start the next test that is due, or note why it can't run. Says whether there was one.
    async fn start_test(&mut self) -> bool {
        if self.is_testing {
            return false;
        }
        let Some(planned) = self.gate.as_mut().and_then(Gate::next_due) else {
            return false;
        };
        match self.prepare_test(&planned).await {
            Ok(None) => {
                let (ctx, work) = (self.context_beside(), self.work);
                self.is_testing = true;
                self.others.push(Box::pin(async move {
                    let outcome = Outcome::of(planned.test.failing(&ctx, work).await);
                    Done::Tested(planned, outcome)
                }));
            }
            Ok(Some(outcome)) => self.record_test(planned, outcome).await,
            Err(e) => {
                let outcome = Outcome::CannotRun(format!("{e:#}"));
                self.record_test(planned, outcome).await;
            }
        }
        true
    }

    /// Open and register what the test reads. An outcome means that it can't run.
    pub(super) async fn prepare_test(&mut self, planned: &Planned<'a>) -> Result<Option<Outcome>> {
        if let Some(why) = self.keeps_from_testing(planned) {
            return Ok(Some(Outcome::Blocked(why)));
        }
        for &model in &planned.reads {
            let unselected = model.has_output() && !self.options.selects(&model.name);
            if unselected && !self.output(model)?.is_built(&self.ctx).await? {
                return Ok(Some(Outcome::Unbuilt(format!(
                    "reads '{}', which is not selected and has not been built",
                    model.name
                ))));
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
        Ok(None)
    }

    /// Start to publish the first model that no test can hold back any more, with those that
    /// go together with it, or report that one did. Says whether there was one.
    fn start_publish(&mut self) -> bool {
        if self.is_publishing {
            return false;
        }
        let gate = self.gate.as_ref();
        let waiting = self.waiting.iter().enumerate();
        let next = waiting
            .filter(|(_, p)| self.may_publish(p.model))
            .min_by_key(|(_, p)| self.schedule.place(p.model));
        let Some((n, _)) = next else {
            return false;
        };
        let publish = self.waiting.remove(n);
        let name = &publish.model.name;
        if let Some(why) = gate.and_then(|g| g.held(name)).map(str::to_string) {
            // One that failed its own tests has them as its error.
            if !gate.is_some_and(|g| g.failed_its_tests(name)) {
                self.not_published(publish.model, &why);
            }
            return true;
        }
        if let Some(why) = self.held_with(publish.model) {
            self.not_published(publish.model, &why);
            return true;
        }
        let models = self.with_its_group(publish);
        let (ctx, commits) = (self.context_beside(), self.commits.clone());
        let (project, root) = (self.work.root(), self.root.clone());
        self.is_publishing = true;
        self.others.push(Box::pin(async move {
            Done::Published(publish_models((project, &root), ctx, commits, models).await)
        }));
        true
    }

    async fn published(&mut self, published: Vec<Published<'a>>) -> Result<()> {
        let mut is_news = false;
        for Published {
            model,
            outcome,
            record,
        } in published
        {
            match outcome {
                Ok(None) => continue,
                Ok(Some(event)) => {
                    self.options.events.send(event);
                    if let Some(record) = record {
                        self.commits.state().record_published(&model.name, record);
                    }
                }
                Err(e) => {
                    let error = publish_failed(model, &e, self.records, &self.options.events);
                    // Those of one transaction fail with one error.
                    if !self.unpublished.contains(&error) {
                        self.unpublished.push(error);
                    }
                }
            }
            is_news = true;
        }
        if !is_news {
            return Ok(());
        }
        stop_at(self.options.stop, Stop::AfterPublish)?;
        self.save_results(false).await
    }

    /// The error of a run that `e` ended, with what else went wrong before it. `why` is what
    /// kept the models from being published that still wait for it.
    fn stopped(mut self, e: anyhow::Error, why: &str) -> anyhow::Error {
        for left in std::mem::take(&mut self.waiting) {
            let with = self.held_with(left.model);
            self.not_published(left.model, with.as_deref().unwrap_or(why));
        }
        let tests = self.gate.as_ref().and_then(Gate::failure);
        let models = self.failures.error().map(|e| e.to_string());
        let earlier = models.into_iter().chain(tests).chain(self.unpublished);
        let earlier: Vec<String> = earlier.collect();
        match earlier.is_empty() {
            true => e,
            false => e.context(earlier.join("\n")),
        }
    }

    /// Report the end of the run. Fails when a test failed or a model was not published.
    fn finish(mut self) -> Result<Vec<ModelStats>> {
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
        if let Some(e) = self.failures.error() {
            problems.insert(0, e.to_string());
            let kind = kind_of(&e).unwrap_or(ErrorKind::Other);
            return Err(kind.error(anyhow!(problems.join("\n"))));
        }
        if !problems.is_empty() {
            return Err(kind.error(anyhow!(problems.join("\n"))));
        }
        Ok(self.stats)
    }
}

/// The warning that `model` still has rows its SQL as it was before wrote.
fn old_rows(model: &Model) -> String {
    // `--full-refresh` leaves the frozen partitions of a `refresh` model alone.
    let (rows, before, flag) = match model.refresh {
        Some(_) => ("frozen partitions", "", "--include-frozen"),
        None => (
            "existing rows",
            model.before_full_refresh(),
            "--full-refresh",
        ),
    };
    let name = &model.name;
    let effect = match model.keep_history {
        true => "write those again that the source still has",
        false => "rebuild them from what the source still has",
    };
    format!(
        "the SQL of model '{name}' has changed, but its {rows} were written by the old SQL; \
         {before}run `pqflow run --select {name} {flag}` to {effect}"
    )
}

pub(super) fn unix_now() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
}
