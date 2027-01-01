//! `Event`, one thing a command did or noticed, and `Events`, where a command sends them.
//!
//! A command takes its `Events` as an argument or in its options. Code that has the
//! command's DataFusion session gets them from there (`Events::of`), so the functions that
//! move files don't each need another argument.

use crate::events::outcomes::{
    Compaction, Decision, LeftWhat, ModelStats, TestCounts, TestResult, TracedColumn,
};
use crate::util::errors::ErrorKind;
use datafusion::prelude::SessionContext;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// One thing a command did or noticed. Match with a `_` arm, and `..` in each variant's
/// fields: later versions add to both.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// Something to look at that stops nothing.
    Warning(String),
    /// A step that takes long, and what it waits for.
    Waiting(String),
    /// A run checked its project and starts on these models, in run order.
    RunStarted { run_id: String, models: Vec<String> },
    /// A run that takes a sample of its sources (`sample`) reads only the rows of `source` whose
    /// `column` is later than `after`, or all of them, and `why`.
    Sampled {
        source: String,
        column: Option<String>,
        after: Option<String>,
        why: Option<String>,
    },
    /// A run reads these models from another `output_dir` instead of building them (`defer`).
    Deferred { models: Vec<String>, from: String },
    /// What a run is going to do with a model, sent for each before the first one starts.
    Decided(Decision),
    /// A model's physical plan (`explain`).
    Planned { model: String, plan: String },
    /// Where a model's SELECT runs, when the project has a cluster (`explain`).
    Placed {
        model: String,
        on_cluster: bool,
        why: String,
    },
    /// A model was skipped: nothing it depends on has changed.
    UpToDate { model: String },
    /// A model was held back by a test that failed, or by a model that did (`keep_going`).
    NotBuilt { model: String, why: String },
    /// The columns of a model that is about to be built, and what each is made of (`openlineage`).
    Traced {
        model: String,
        columns: Vec<TracedColumn>,
    },
    /// A model's build starts. It ends with `Built` or `ModelFailed`.
    Building {
        model: String,
        /// The sources and the models that its SQL reads.
        reads: Vec<String>,
    },
    /// A model's build is tried once more, and why; the text names the model.
    Retrying { model: String, why: String },
    /// A model's output is in place.
    Built(ModelStats),
    /// How many rows of a model that was built or skipped are in quarantine, and how many of
    /// them failed each check, such as `amount not_null`. Sent, also for none, for each model
    /// that has a check with that severity.
    Quarantined {
        model: String,
        rows: u64,
        checks: BTreeMap<String, u64>,
    },
    /// How many rows an incremental run of a model found, but left out as it couldn't tell whether
    /// they are new. Sent if there are any, after a `Warning` that says why.
    LeftOut { model: String, rows: u64 },
    /// A model could not be built, or was built and could not be published. The run stops
    /// after the models that are being built, except when it was only the publishing, or with
    /// `keep_going`.
    ModelFailed {
        model: String,
        error: String,
        kind: ErrorKind,
    },
    /// One executed plan of a built model, with its metrics (`analyze`).
    Analyzed {
        model: String,
        label: String,
        plan: String,
    },
    /// A model's old output was kept as a snapshot, at `path` below the output directory.
    SnapshotKept { model: String, path: String },
    /// A run erased keys from a model's output (`erase_when`) and deleted the snapshots that had
    /// them. `keys` is `None` when the output doesn't say, as it had other columns.
    Erased {
        model: String,
        keys: Option<usize>,
        snapshots: usize,
    },
    /// A model's output was copied to its database table.
    Published {
        model: String,
        table: String,
        rows: u64,
        /// The whole table was replaced, not only the changed rows.
        replaced: bool,
        elapsed: Duration,
    },
    /// A built model was not published, because of a test.
    NotPublished { model: String, why: String },
    /// A test ran, or could not. `text` is what the command line prints for it, if anything.
    Tested {
        result: TestResult,
        text: Option<String>,
    },
    /// There was no test to run, and why.
    NoTests { why: String },
    /// `test` is over.
    TestsFinished(TestCounts),
    /// Every model of a run is done. A run that stops early ends with an error instead.
    RunFinished {
        built: Vec<ModelStats>,
        skipped: usize,
        elapsed: Duration,
        /// Set when the run had tests.
        tests: Option<TestCounts>,
    },
    /// `compact` is done with a model.
    Compacted(Compaction),
    /// `rollback` put a model's snapshot in place of its output. The `published` table, if it
    /// has one, is behind until the next run.
    RolledBack {
        model: String,
        snapshot: String,
        published: Option<String>,
    },
    /// `rename` gave the output of `from` to the model `to`.
    Renamed { from: String, to: String },
    /// `clean` removed something that a model which is gone had left: a path below
    /// `output_dir`, or a table.
    Removed {
        model: String,
        what: LeftWhat,
        at: String,
    },
    /// A run of `watch` failed; it goes on watching.
    RunFailed { error: String },
    /// `watch` waits for the next change.
    Watching,
}

/// Where a command sends its events: a function that the command waits for. Models that are
/// built at the same time can call it from several threads. The default drops the events.
#[derive(Clone, Default)]
pub struct Events(Option<Arc<dyn Fn(Event) + Send + Sync>>);

impl Events {
    pub fn to(handler: impl Fn(Event) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(handler)))
    }

    pub(crate) fn send(&self, event: Event) {
        if let Some(handler) = &self.0 {
            handler(event);
        }
    }

    pub(crate) fn warn(&self, text: impl Into<String>) {
        self.send(Event::Warning(text.into()));
    }

    /// Have `ctx`, and the contexts made from it later, carry these events.
    pub(crate) fn attach(&self, ctx: &SessionContext) {
        let state = ctx.state_ref();
        let mut state = state.write();
        state.config_mut().set_extension(Arc::new(self.clone()));
    }

    /// The events `ctx` carries; none are sent if none were attached.
    pub(crate) fn of(ctx: &SessionContext) -> Self {
        let events = ctx.state_ref().read().config().get_extension::<Self>();
        events.map(|e| (*e).clone()).unwrap_or_default()
    }
}

impl fmt::Debug for Events {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = if self.0.is_some() {
            "handled"
        } else {
            "dropped"
        };
        write!(f, "Events({state})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn a_session_carries_the_events_it_was_given() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let events = Events::to({
            let seen = seen.clone();
            move |event| seen.lock().unwrap().push(event)
        });
        let ctx = SessionContext::new();
        Events::of(&ctx).warn("dropped");
        events.attach(&ctx);
        Events::of(&ctx).warn("one");
        // As `model_context` makes the context of a model with a memory limit.
        let copy = SessionContext::new_with_state(ctx.state());
        Events::of(&copy).warn("two");
        let expected = ["one", "two"].map(|text| Event::Warning(text.to_string()));
        assert_eq!(*seen.lock().unwrap(), expected);
    }
}
