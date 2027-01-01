//! `run --test`: whether a test compares models of different days.
//!
//! A test of several models fails when one of them has rows that another one doesn't have yet.
//! That says nothing about the data if the run left out the other one, so such a failure is
//! only a warning. A model outside the selection that is still up to date is as good as one
//! that the run found so. Its files and those of its sources tell, without opening a source.
//! What they can't tell, as for a database, counts as out of date.

use crate::engine::runner::run_loop::Run;
use crate::engine::runner::testing::{made_of, Outcome, Planned};
use crate::engine::runner::up_to_date::register_stores;
use crate::project::dag::Model;
use anyhow::Result;

impl<'a> Run<'a> {
    /// What a test reads that this run could not open or build, if there is any.
    pub(super) fn keeps_from_testing(&self, planned: &Planned<'a>) -> Option<String> {
        let tables = planned.test.tables();
        if let Some(source) = tables.iter().find(|t| self.failures.has_source(t)) {
            return Some(format!("reads '{source}', which could not be opened"));
        }
        let model = self.gate.as_ref()?.first_not_built(&planned.reads)?;
        Some(format!("reads '{}', which was not built", model.name))
    }

    /// Record what came of a test. Whether what it reads is out of date is only asked if it
    /// failed.
    pub(super) async fn record_test(&mut self, planned: Planned<'a>, outcome: Outcome) {
        let is_failure = matches!(outcome, Outcome::Ran(_) | Outcome::CannotRun(_))
            && planned.test.is_failed_by(&outcome);
        if is_failure {
            self.note_out_of_date(&planned).await;
        }
        if let Some(gate) = &mut self.gate {
            gate.record(planned, outcome, self.records);
        }
    }

    /// Have the gate hold nothing back for a test of several models that reads one which is
    /// out of date. Says whether it does.
    pub(super) async fn note_out_of_date(&mut self, planned: &Planned<'a>) -> bool {
        let tables = planned.test.tables();
        let models = tables.iter().filter(|t| self.work.dag().get(t).is_some());
        if models.count() < 2 {
            return false;
        }
        for &model in &planned.reads {
            let is_left_out = model.has_output() && !self.options.selects(&model.name);
            if is_left_out && !self.is_current(model).await {
                if let Some(gate) = &mut self.gate {
                    let name = &model.name;
                    let why =
                        format!("reads '{name}', which is not selected and may be out of date");
                    gate.hold_nothing(planned.id, why);
                }
                return true;
            }
        }
        false
    }

    /// Whether `model`, which is done, and all that it is made from are up to date.
    async fn is_current(&mut self, model: &'a Model) -> bool {
        let made_of = made_of(self.work.dag(), model);
        for earlier in self.work.dag().models() {
            let is_part = earlier.name == model.name || made_of.contains(earlier.name.as_str());
            if !is_part || !earlier.has_output() {
                continue;
            }
            let is_current = match self.options.selects(&earlier.name) {
                true => !self.unbuilt.contains(earlier.name.as_str()),
                // An error is one more thing that can't be told.
                false => self.is_unchanged(earlier).await.unwrap_or(false),
            };
            if !is_current {
                return false;
            }
        }
        true
    }

    /// Whether the run would skip `model` if it were selected.
    async fn is_unchanged(&mut self, model: &Model) -> Result<bool> {
        // The run opened only the sources of the selected models.
        register_stores(&self.ctx, self.work, &[model])?;
        let inputs = (self.measured).inputs(&self.ctx, self.work, model).await?;
        Ok(self.is_of_now(model)
            && self.commits.state().is_up_to_date(model, &inputs)
            && !self.commits.state().vars_changed(model))
    }
}
