//! What happens to a model before it is built: it is skipped, or its inputs are measured
//! and what its SQL reads is registered.

use crate::engine::cluster::{self, Job};
use crate::engine::publish::Since;
use crate::engine::query::explain_model;
use crate::engine::runner::build::{build_view, Build};
use crate::engine::runner::deciding::Deciding;
use crate::engine::runner::full_refresh::left_alone;
use crate::engine::runner::partitions::RefreshRun;
use crate::engine::runner::publishing::{
    is_published, needs_all_rows, needs_deleted, published_watermark, ToPublish,
};
use crate::engine::runner::renamed;
use crate::engine::runner::run_loop::Run;
use crate::engine::runner::testing::Gate;
use crate::engine::runner::untouched::Comparing;
use crate::engine::runner::up_to_date::{is_incremental, is_of_now};
use crate::engine::runner::write::ReplaceRun;
use crate::engine::runner::{add_warning, record_built, record_failure, record_quarantined};
use crate::events::event::Event;
use crate::events::outcomes::ModelStatus;
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::{register_view, Output};
use crate::outputs::quarantine;
use crate::outputs::snapshot;
use crate::outputs::state::{Inputs, Uses};
use crate::project::config::OnVarsChange;
use crate::project::dag::{reads, Model};
use crate::project::lineage::trace_model;
use crate::project::vars::in_words;
use crate::util::errors::{kind_of, ErrorKind};
use anyhow::{anyhow, bail, Result};
use std::collections::{BTreeMap, BTreeSet};

/// What is left to do for models that became ready together, once they are registered or
/// skipped.
#[derive(Default)]
pub(super) struct Batch<'a> {
    pub(super) build: Vec<Build>,
    /// Each model of `build`, by name.
    pub(super) starting: BTreeMap<String, Starting<'a>>,
    /// The views, and the skipped models whose table is behind.
    pub(super) publish: Vec<ToPublish<'a>>,
}

/// A model from when it is prepared until its build ends.
pub(super) struct Starting<'a> {
    pub(super) model: &'a Model,
    /// Measured before the build, so a source changed while the model runs is seen as
    /// changed next time.
    pub(super) inputs: Inputs,
    pub(super) publish: ToPublish<'a>,
    pub(super) deciding: Option<Deciding>,
    pub(super) comparing: Comparing,
    /// What it uses of the models it reads, if that is known.
    pub(super) uses: Option<Uses>,
    /// The warning to give once it is built, if a new value of a variable drops its rows, or
    /// would without `full_refresh = false`.
    pub(super) about_values: Option<String>,
}

impl<'a> Run<'a> {
    /// Register the views and what they read, and collect what is to be built. After an error
    /// none of `models` is. With `--keep-going` a model that fails is left out of the others.
    pub(super) async fn prepare(&mut self, models: &[&'a Model]) -> Result<Batch<'a>> {
        let mut batch = Batch::default();
        let may_build = models.iter().copied().filter(|m| self.may_build(m));
        let may_build: Vec<&Model> = may_build.collect();
        (self.measured).add(&self.ctx, self.work, may_build).await;
        for &model in models {
            let selected = self.options.selects(&model.name);
            if selected && (self.is_held(model) || self.is_left_out(model)) {
                continue;
            }
            let prepared = match (selected, model.has_output()) {
                (true, true) => self.prepare_output(model, &mut batch).await,
                (true, false) => self.prepare_view(model, &mut batch).await,
                (false, _) => self.register_unselected(model).await,
            };
            if let Err(e) = prepared {
                if selected {
                    record_failure(self.records, &self.options.events, &model.name, &e, None);
                    if self.options.keep_going {
                        self.note_not_built(model);
                        self.failures.add_model(model, &e);
                        continue;
                    }
                }
                return Err(e);
            }
        }
        Ok(batch)
    }

    /// Whether `model` is one that is built, or skipped, for what it reads, and that isn't known
    /// to be skipped.
    fn may_build(&self, model: &Model) -> bool {
        let stage = self.schedule.stage(model);
        let is_held = |gate: &Gate| gate.keeps_from_building(&model.name, stage).is_some();
        self.options.selects(&model.name)
            && model.has_output()
            && !self.up_to_date.contains(model.name.as_str())
            && !self.gate.as_ref().is_some_and(is_held)
    }

    /// Whether a model that failed keeps `model` from being built. Reports it if it does.
    fn is_left_out(&mut self, model: &'a Model) -> bool {
        let Some((why, kind)) = self.failures.leaves_out(model) else {
            return false;
        };
        self.note_not_built(model);
        self.options.events.send(Event::NotBuilt {
            model: model.name.clone(),
            why: why.clone(),
        });
        if let Some(r) = self.records.iter_mut().find(|r| r.name == model.name) {
            r.error = Some(why);
            r.error_kind = Some(kind);
        }
        true
    }

    /// Have the tests that read `model` say that they can't run, and what is published together
    /// with it wait for the next run.
    fn note_not_built(&mut self, model: &'a Model) {
        self.unbuilt.insert(&model.name);
        if let Some(gate) = &mut self.gate {
            gate.not_built(&model.name);
        }
    }

    /// Whether a failed test keeps `model` from being built. Reports it if it does.
    fn is_held(&mut self, model: &Model) -> bool {
        let Some(gate) = &mut self.gate else {
            return false;
        };
        let stage = self.schedule.stage(model);
        let why = gate.keeps_from_building(&model.name, stage);
        let Some(why) = why.map(str::to_string) else {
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
        if let Some(e) = self.failures.of_source(model) {
            self.broken_views.insert(model.name.clone(), e);
            return Ok(());
        }
        if let Err(e) = register_view(&self.ctx, model).await {
            self.broken_views.insert(model.name.clone(), e);
        }
        Ok(())
    }

    /// Register the `unread` outputs that `model` reads, through views too. What
    /// plans the model's SQL needs them.
    pub(super) async fn register_read(&mut self, model: &Model) -> Result<()> {
        for table in reads(self.work.dag(), model).tables.into_values() {
            self.register(table).await?;
        }
        Ok(())
    }

    /// Register the output of `model` if it is one of `unread`.
    pub(super) async fn register(&mut self, model: &Model) -> Result<()> {
        if self.unread.remove(model.name.as_str()) {
            let sorted = self.commits.state().built_as_defined(model);
            self.output(model)?.register(&self.ctx, sorted).await?;
        }
        Ok(())
    }

    /// The model's output as the run so far has left it.
    pub(super) fn output<'m>(&self, model: &'m Model) -> Result<Output<'m>> {
        Output::saved(self.work, &self.commits.state(), model)
    }

    async fn prepare_view(&mut self, model: &'a Model, batch: &mut Batch<'a>) -> Result<()> {
        self.check_read(model)?;
        self.register_read(model).await?;
        self.explain(model).await?;
        self.trace(model).await?;
        let stats = build_view(&self.ctx, &self.root, model).await?;
        self.options.events.send(Event::Built(stats.clone()));
        record_built(self.records, &stats);
        self.stats.push(stats);
        batch.publish.push(ToPublish {
            model,
            out: None,
            since: None,
        });
        Ok(())
    }

    /// Skip a table or incremental model that is up to date, or add it to `batch`.
    async fn prepare_output(&mut self, model: &'a Model, batch: &mut Batch<'a>) -> Result<()> {
        if self.options.full_refresh && !model.full_refresh {
            let warning = left_alone(model);
            self.options.events.warn(&warning);
            add_warning(self.records, &model.name, warning);
        }
        let output = self.output(model)?;
        // Before a look at what it reads, as its sources aren't open.
        if self.up_to_date.contains(model.name.as_str()) {
            return self.leave_as_it_is(model, output, batch).await;
        }
        self.check_read(model)?;
        let inputs = (self.measured).inputs(&self.ctx, self.work, model).await?;
        // An incremental model starts again when a variable it uses has a new value.
        self.check_keys(model)?;
        let keeps_rows = model.on_vars_change == OnVarsChange::Rebuild
            && model.keeps_old_values()
            && self.has_new_values(model);
        let restart = self.note_changed_values(model) && is_incremental(model);
        if !restart && self.is_up_to_date(&inputs, &output).await? {
            return self.leave_as_it_is(model, output, batch).await;
        }
        if self.is_untouched(model, &inputs, &output).await? {
            return self.leave_as_it_is(model, output, batch).await;
        }
        let comparing = self.comparing(model, &inputs, &output).await;
        let earlier = renamed::earlier_names(&self.commits.state(), &output);
        let warning = renamed::warning(&self.ctx, &self.root, earlier, &output, false).await?;
        if let Some(warning) = warning {
            self.options.events.warn(&warning);
            add_warning(self.records, &model.name, warning);
        }
        self.register_read(model).await?;
        self.explain(model).await?;
        self.trace(model).await?;
        let job = self.cluster_job(model).await?;
        let since = match self.options.refreshes(model) || restart || needs_all_rows(model) {
            true => None,
            false => published_watermark(&self.ctx, &output, &self.commits).await?,
        };
        let since = since.map(|watermark| Since {
            watermark,
            now: self.now,
            deleted: None,
            added: None,
        });
        let loses_rows = restart && !self.options.refreshes(model) && drops_old_rows(model);
        let about_values = match (loses_rows || keeps_rows) && output.has_rows(&self.ctx).await? {
            true => Some(self.about_values(model)),
            false => None,
        };
        let finds_deleted = since.is_some() && needs_deleted(model);
        let deciding = self.deciding(model).await?;
        let uses = self.uses(model, &inputs).await;
        let publish = ToPublish {
            model,
            out: Some(output.location.clone()),
            since,
        };
        let starting = Starting {
            model,
            inputs,
            publish,
            deciding: deciding.clone(),
            comparing: comparing.clone(),
            uses,
            about_values,
        };
        batch.starting.insert(model.name.clone(), starting);
        batch.build.push(Build {
            model: model.clone(),
            out: output.location,
            refresh: RefreshRun {
                now: self.now,
                include_frozen: self.options.include_frozen,
                full_refresh: self.options.refreshes(model),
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
            finds_deleted,
            deciding,
            comparing,
            job,
        });
        Ok(())
    }

    /// Skip a model, and have it published if its table is behind.
    async fn leave_as_it_is(
        &mut self,
        model: &'a Model,
        output: Output<'a>,
        batch: &mut Batch<'a>,
    ) -> Result<()> {
        self.skip(model);
        let quarantined = quarantine::saved(&self.ctx, &self.root, model).await?;
        record_quarantined(self.records, &self.options.events, &model.name, quarantined);
        // State from before the SQL and the parts of a definition were kept learns them here.
        self.commits.state().record_sql(model);
        self.commits.state().learn_definition(model);
        let Some(publish) = &model.publish else {
            return Ok(());
        };
        if is_published(&self.ctx, &output, &self.commits).await {
            let mut state = self.commits.state();
            state.learn_place(&model.name, publish.place());
        } else {
            // A publish takes an output that is not registered for an empty one.
            self.register(model).await?;
            self.register_read(model).await?;
            batch.publish.push(ToPublish {
                model,
                out: Some(output.location),
                since: None,
            });
        }
        Ok(())
    }

    /// Fails if a source or a view that `model` names isn't there.
    fn check_read(&self, model: &Model) -> Result<()> {
        if let Some(e) = self.failures.of_source(model) {
            return Err(e);
        }
        for dep in &model.deps {
            if let Some(e) = self.broken_views.get(dep) {
                let error = anyhow!("model '{}' reads view '{dep}': {e:#}", model.name);
                return Err(kind_of(e).unwrap_or(ErrorKind::Other).error(error));
            }
        }
        Ok(())
    }

    /// Whether a variable the model uses, or one that a model it reads uses,
    /// has another value than in the last build. A model that appends all the same has the
    /// rows of the old value too, so neither it nor its readers start again.
    fn note_changed_values(&mut self, model: &Model) -> bool {
        if model.keeps_old_values() {
            return false;
        }
        let changed = self.has_new_values(model);
        if changed {
            self.values_changed.insert(model.name.clone());
        }
        changed
    }

    /// Fails for a model that would have rows of two values of a key: the same person would be
    /// two in it.
    fn check_keys(&self, model: &Model) -> Result<()> {
        let builds_all_again = match model.refresh {
            Some(_) => self.options.refreshes(model) && self.options.include_frozen,
            None => self.options.refreshes(model),
        };
        let keeps_rows = model.keeps_old_values() || !drops_old_rows(model);
        if builds_all_again || !is_incremental(model) || !keeps_rows {
            return Ok(());
        }
        let Some(key) = self.commits.state().changed_key(model) else {
            return Ok(());
        };
        let name = &model.name;
        let frozen = match model.refresh {
            Some(_) => " --include-frozen",
            None => "",
        };
        bail!(
            "model '{name}' has rows that were made with another value of key '{key}', and would \
             keep them, so one text would have two hashes in it; to make all rows again from what \
             the source still has, {}run `pqflow run --full-refresh{frozen} --select {name}`",
            model.before_full_refresh()
        );
    }

    pub(super) fn has_new_values(&self, model: &Model) -> bool {
        self.commits.state().vars_changed(model) || self.reads_any(model, &self.values_changed)
    }

    /// The warning about a model that a new value rebuilds without its old rows, or that keeps
    /// them because of `full_refresh = false`.
    fn about_values(&self, model: &Model) -> String {
        let name = &model.name;
        let why = match self.commits.state().changed_vars(model).as_slice() {
            [] => format!("model '{name}' reads a table that was rebuilt for a changed variable"),
            [one] => format!("{} of model '{name}' has changed", in_words(one)),
            many => format!(
                "{} of model '{name}' have changed",
                many.iter()
                    .map(|one| in_words(one))
                    .collect::<Vec<_>>()
                    .join(" and ")
            ),
        };
        if self.commits.state().changed_key(model).is_some() {
            return format!("{why}, so its output was rebuilt from what the source still has");
        }
        if !model.full_refresh {
            return format!(
                "{why}, but its rows stay as they are, because of full_refresh = false; only the \
                 rows that this run added have the new value. To do so without a warning, set \
                 on_vars_change = \"append\""
            );
        }
        format!(
            "{why}, so its output was rebuilt from what the source still has; to keep the rows \
             and add the new ones, set on_vars_change = \"append\""
        )
    }

    fn reads_any(&self, model: &Model, names: &BTreeSet<String>) -> bool {
        let read = reads(self.work.dag(), model).tables;
        read.keys().any(|t| names.contains(*t))
    }

    async fn is_up_to_date(&mut self, inputs: &Inputs, output: &Output<'_>) -> Result<bool> {
        let model = output.model;
        // `--full-refresh` asks for incremental models to restart.
        let restart = self.options.refreshes(model) && is_incremental(model);
        Ok(self.options.skip_up_to_date
            && !restart
            && !self.reads_any(model, &self.rebuilt)
            && self.is_of_now(model)
            && self.commits.state().is_up_to_date(model, inputs)
            && output.is_built(&self.ctx).await?)
    }

    /// Whether the time since the last build can't have changed the output.
    pub(super) fn is_of_now(&self, model: &Model) -> bool {
        is_of_now(self.work.dag(), &self.commits.state(), self.now, model)
    }

    fn skip(&mut self, model: &'a Model) {
        self.options.events.send(Event::UpToDate {
            model: model.name.clone(),
        });
        self.unread.insert(&model.name);
        self.skipped += 1;
        if let Some(r) = self.records.iter_mut().find(|r| r.name == model.name) {
            r.status = ModelStatus::Skipped;
            r.why.clear();
        }
    }

    async fn explain(&mut self, model: &Model) -> Result<()> {
        if self.options.explain {
            let plan = explain_model(&self.ctx, model).await?;
            self.options.events.send(Event::Planned {
                model: model.name.clone(),
                plan,
            });
        }
        Ok(())
    }

    async fn trace(&mut self, model: &Model) -> Result<()> {
        if self.options.trace {
            let columns = trace_model(&self.ctx, model).await?;
            self.options.events.send(Event::Traced {
                model: model.name.clone(),
                columns,
            });
        }
        Ok(())
    }

    /// The model's query on the cluster, if it runs there.
    async fn cluster_job(&mut self, model: &Model) -> Result<Option<Job>> {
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
}

/// Whether a build that starts again drops the rows that the source no longer has.
fn drops_old_rows(model: &Model) -> bool {
    model.refresh.is_none() && !model.keep_history
}
