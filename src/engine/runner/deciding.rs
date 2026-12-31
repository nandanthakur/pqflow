//! `replace = "after_tests"`: with `--test`, a model's new output is tested where it is staged,
//! and takes the place of the old one only if it passes.
//!
//! A test decides if all else that it reads is there before the model is built: sources, and
//! models that this one is made from. The others run when their last model is built, as ever.
//! The build itself runs the tests, between the last staged row and the first change to the
//! output. So a run that dies during them has changed nothing, and a rejected model is one that
//! failed to build, which the next run builds again. Only the run goes on, as after any test.

use crate::engine::runner::prepare::Starting;
use crate::engine::runner::run_loop::Run;
use crate::engine::runner::testing::{Outcome, Planned, Test};
use crate::events::event::Event;
use crate::outputs::output_write::OutputWrite;
use crate::outputs::remote_output::{stop_at, Stop};
use crate::project::config::Replace;
use crate::project::dag::Model;
use crate::project::loaded::Loaded;
use anyhow::Result;
use datafusion::prelude::*;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

/// The tests that decide about a model's new output, and what came of them.
#[derive(Clone)]
pub(super) struct Deciding {
    loaded: Arc<Loaded>,
    tests: Arc<Vec<Due>>,
    outcomes: Arc<Mutex<Vec<(usize, Outcome)>>>,
}

struct Due {
    id: usize,
    test: Test,
    /// Why what it reads could not be opened.
    broken: Option<String>,
}

/// A new output that failed its tests.
#[derive(Debug)]
struct Rejected;

impl fmt::Display for Rejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "its new output failed its tests, so the one before stays"
        )
    }
}

impl std::error::Error for Rejected {}

pub(super) fn is_rejected(e: &anyhow::Error) -> bool {
    e.is::<Rejected>()
}

impl Deciding {
    /// Test what `write` has staged. Fails if a test does that isn't only a warning.
    pub(super) async fn check(
        &self,
        ctx: &SessionContext,
        write: &OutputWrite<'_>,
        stop: Option<Stop>,
    ) -> Result<()> {
        // Nothing reads the model by its name before it is built, and then it is registered anew.
        write.staged().register(ctx, false).await?;
        let mut outcomes = Vec::new();
        for Due { id, test, broken } in self.tests.iter() {
            let outcome = match broken {
                Some(why) => Outcome::CannotRun(why.clone()),
                None => Outcome::of(test.failing(ctx, &self.loaded).await),
            };
            outcomes.push((*id, outcome));
        }
        let name = write.output.model.name.as_str();
        ctx.deregister_table(name)?;
        let is_rejected = (self.tests.iter())
            .zip(&outcomes)
            .any(|(due, (_, outcome))| due.test.is_failed_by(outcome));
        // A build that starts over tests again.
        *self.outcomes.lock().unwrap_or_else(PoisonError::into_inner) = outcomes;
        stop_at(stop, Stop::AfterDeciding)?;
        match is_rejected {
            true => Err(Rejected.into()),
            false => Ok(()),
        }
    }

    pub(super) fn take(&self) -> Vec<(usize, Outcome)> {
        std::mem::take(&mut self.outcomes.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl<'a> Run<'a> {
    /// The tests that decide whether the new output of `model` replaces the old one.
    pub(super) async fn deciding(&mut self, model: &'a Model) -> Result<Option<Deciding>> {
        if model.replace != Replace::AfterTests {
            return Ok(None);
        }
        let Some(gate) = &self.gate else {
            self.options.events.warn(format!(
                "model '{}' sets replace = \"after_tests\", but this run doesn't test: its output \
                 is replaced as it is; add --test",
                model.name
            ));
            return Ok(None);
        };
        let mut tests = Vec::new();
        for planned in gate.deciding(model) {
            let broken = match self.prepare_test(&planned).await {
                Ok(None) => None,
                Ok(Some(outcome)) => Some(outcome.why()),
                Err(e) => Some(format!("{e:#}")),
            };
            let Planned { id, test, .. } = planned;
            tests.push(Due { id, test, broken });
        }
        Ok(Some(Deciding {
            loaded: Arc::new(Loaded::clone(self.work)),
            tests: Arc::new(tests),
            outcomes: Arc::default(),
        }))
    }

    /// Note what came of the tests that decided about `starting`, once they have.
    pub(super) fn decided(&mut self, starting: &Starting<'a>, is_rejected: bool) {
        let model = starting.model;
        let outcomes = starting.deciding.iter().flat_map(Deciding::take);
        if let Some(gate) = &mut self.gate {
            for (id, outcome) in outcomes {
                gate.record_decided(id, outcome, self.records);
            }
        }
        if is_rejected {
            self.options.events.send(Event::NotBuilt {
                model: model.name.clone(),
                why: Rejected.to_string(),
            });
        }
    }
}
