//! `pqflow run --test`: which test runs when, and what a failure holds back.
//!
//! A test is due when all the models it reads are done, looking through views. When it
//! fails, the selected models it reads are held back, and so is what is made from them. A
//! model that is held back is not published, nor built if it isn't yet. A publish therefore
//! waits for the tests of the model and of all it is made from.
//!
//! A test that reads only sources runs before the first model that reads one of them, and holds
//! back all that do. `test_sources = false` leaves these out.
//!
//! A test that also reads a model which the run left out can't say which side is wrong. One
//! whose model was not built doesn't run, and one whose unselected model is out of date only
//! warns (`out_of_date`). Neither holds anything back.
//!
//! The run state knows nothing of tests: a model that is up to date is tested again.
//!
//! The build of a model with `replace = "after_tests"` runs the tests that need no later model
//! itself (`deciding`). They are recorded here as the others are.

use crate::engine::checks::{self, ensure_readable, Case, Failing};
use crate::engine::data_tests::{self, SqlTest};
use crate::engine::runner::schedule::stages;
use crate::engine::runner::RunOptions;
use crate::events::event::Event;
use crate::events::outcomes::{ModelResult, ModelStatus, TestCounts, TestResult, TestStatus};
use crate::project::config::Severity;
use crate::project::dag::{models_read, reads, Dag, Model};
use crate::project::loaded::Loaded;
use crate::util::errors::ErrorKind;
use anyhow::{bail, Result};
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone)]
pub(super) enum Test {
    Column(Case),
    Sql(SqlTest),
}

impl Test {
    /// The sources and models it names.
    pub(super) fn tables(&self) -> BTreeSet<String> {
        match self {
            Test::Column(case) => case.tables(),
            Test::Sql(test) => test.reads.clone(),
        }
    }

    fn severity(&self) -> Severity {
        match self {
            Test::Column(case) => case.severity,
            Test::Sql(test) => test.severity,
        }
    }

    fn into_warning(self) -> Self {
        let severity = Severity::Warn;
        match self {
            Test::Column(case) => Test::Column(Case { severity, ..case }),
            Test::Sql(test) => Test::Sql(SqlTest { severity, ..test }),
        }
    }

    /// Whether `outcome` fails it, and isn't only a warning.
    pub(super) fn is_failed_by(&self, outcome: &Outcome) -> bool {
        match outcome {
            Outcome::Ran(failing) => failing.count() > 0 && self.severity() != Severity::Warn,
            _ => true,
        }
    }

    fn label(&self) -> String {
        match self {
            Test::Column(case) => case.label(),
            Test::Sql(test) => format!("SQL test '{}'", test.name),
        }
    }

    /// What `pqflow test` prints after the mark.
    fn printed(&self) -> String {
        match self {
            Test::Column(case) => format!("{}  {}.{}", case.kind(), case.table, case.column),
            Test::Sql(test) => format!("sql  {}", test.name),
        }
    }

    /// What it finds; what it reads is registered on `ctx`.
    pub(super) async fn failing(&self, ctx: &SessionContext, loaded: &Loaded) -> Result<Failing> {
        match self {
            Test::Column(case) => {
                for model in case.tables().iter().filter_map(|t| loaded.dag().get(t)) {
                    ensure_readable(ctx, loaded.dag(), model).await?;
                }
                checks::failing(ctx, loaded, case).await
            }
            Test::Sql(test) => {
                let rows = data_tests::failing_rows(ctx, loaded, test).await?;
                Ok(Failing::Rows(rows))
            }
        }
    }
}

/// A test that is due.
pub(super) struct Planned<'a> {
    pub(super) id: usize,
    pub(super) test: Test,
    /// The models it reads, views and what is behind them included, in run order.
    pub(super) reads: Vec<&'a Model>,
}

/// A test without an outcome yet.
struct Open<'a> {
    /// `None` while it runs.
    test: Option<Test>,
    reads: Vec<&'a Model>,
    /// The models it can hold back: those, or without any the readers of its sources, and all
    /// that is made from them.
    holds: BTreeSet<&'a str>,
    /// The first stage that waits for it: the one after those of the models it reads.
    stage: usize,
    /// Why it holds nothing back, if it doesn't.
    only_warns: Option<String>,
}

pub(super) enum Outcome {
    Ran(Failing),
    /// Counts as a failure.
    CannotRun(String),
    /// A model it reads was not built in this run. Holds nothing back.
    Blocked(String),
    /// A model it reads is not selected and was never built. Holds nothing back.
    Unbuilt(String),
}

impl Outcome {
    pub(super) fn of(found: Result<Failing>) -> Self {
        match found {
            Ok(failing) => Self::Ran(failing),
            Err(e) => Self::CannotRun(format!("{e:#}")),
        }
    }

    /// Why it didn't run.
    pub(super) fn why(self) -> String {
        match self {
            Self::Ran(failing) => failing.summary(),
            Self::CannotRun(why) | Self::Blocked(why) | Self::Unbuilt(why) => why,
        }
    }
}

struct Held {
    why: String,
    /// Its own tests failed.
    failed: bool,
    /// The first stage that waits for the test that holds it back; of the earliest, if several do.
    stage: usize,
}

/// The tests of one run and what they have held back so far.
pub(super) struct Gate<'a> {
    dag: &'a Dag,
    options: &'a RunOptions<'a>,
    /// The tests without an outcome, by their place in the project.
    tests: BTreeMap<usize, Open<'a>>,
    /// The models that the run has built or skipped, or won't build any more.
    done: BTreeSet<&'a str>,
    held: BTreeMap<&'a str, Held>,
    not_built: BTreeSet<String>,
    results: &'a mut Vec<TestResult>,
    counts: TestCounts,
}

impl<'a> Gate<'a> {
    /// Fails for a test whose models can't be told, as it could hold none of them back.
    pub(super) fn new(
        loaded: &'a Loaded,
        options: &'a RunOptions<'a>,
        results: &'a mut Vec<TestResult>,
    ) -> Result<Self> {
        checks::known_tables(loaded.config(), loaded.dag())?;
        let sql_tests = data_tests::load(loaded)?;
        for test in &sql_tests {
            if let Some(reason) = &test.invalid {
                bail!("{}: {reason}; nothing was built", test.path());
            }
        }
        let dag = loaded.dag();
        let columns = checks::cases(loaded.config()).into_iter();
        // A check of a source against a model says nothing about that model.
        let columns = columns.filter(|c| match dag.get(&c.table) {
            Some(_) => options.selects(&c.table),
            None => models_read(dag, &c.tables()).is_empty(),
        });
        let stage_of = stages(dag);
        let tests = columns
            .map(Test::Column)
            .chain(sql_tests.into_iter().map(Test::Sql))
            .filter_map(|test| {
                let tables = test.tables();
                let reads = models_read(dag, &tables);
                let is_due = match reads.is_empty() {
                    true => loaded.config().test_sources && reads_one(dag, options, &tables),
                    false => reads.iter().any(|m| options.selects(&m.name)),
                };
                let stage = reads.iter().map(|m| stage_of[m.name.as_str()] + 1).max();
                let holds = match reads.is_empty() {
                    true => made_from(dag, &readers(dag, &tables)),
                    false => made_from(dag, &reads),
                };
                is_due.then(|| Open {
                    test: Some(test),
                    holds,
                    stage: stage.unwrap_or(0),
                    reads,
                    only_warns: None,
                })
            })
            .enumerate()
            .collect();
        Ok(Self {
            dag: loaded.dag(),
            options,
            tests,
            done: BTreeSet::new(),
            held: BTreeMap::new(),
            not_built: BTreeSet::new(),
            results,
            counts: TestCounts::default(),
        })
    }

    /// Note that `model` was built or skipped, or won't be built any more.
    pub(super) fn finish(&mut self, model: &'a Model) {
        self.done.insert(&model.name);
    }

    /// The tests that read `model` and otherwise only what is there before it is built.
    /// Without `model` among what they read, as its new output isn't in place. None is due
    /// before `model` is done, and by then `record_decided` has those that ran.
    pub(super) fn deciding(&self, model: &'a Model) -> Vec<Planned<'a>> {
        let before = made_of(self.dag, model);
        let mut deciding = Vec::new();
        for (id, open) in &self.tests {
            let (own, others): (Vec<&Model>, Vec<&Model>) =
                open.reads.iter().partition(|m| m.name == model.name);
            let is_ready = others.iter().all(|m| before.contains(m.name.as_str()));
            let Some(test) = open.test.as_ref().filter(|_| !own.is_empty() && is_ready) else {
                continue;
            };
            deciding.push(Planned {
                id: *id,
                test: test.clone(),
                reads: others,
            });
        }
        deciding
    }

    /// Have a failure of the test `id` be only a warning, and say `why`.
    pub(super) fn hold_nothing(&mut self, id: usize, why: String) {
        if let Some(open) = self.tests.get_mut(&id) {
            open.only_warns = Some(why);
        }
    }

    /// Record the outcome of a test that `deciding` gave.
    pub(super) fn record_decided(
        &mut self,
        id: usize,
        outcome: Outcome,
        records: &mut [ModelResult],
    ) {
        let taken = self.tests.get_mut(&id).and_then(|open| {
            let (test, reads) = (open.test.take()?, open.reads.clone());
            Some(Planned { id, test, reads })
        });
        if let Some(planned) = taken {
            self.record(planned, outcome, records);
        }
    }

    /// Take the first test whose models are all done.
    pub(super) fn next_due(&mut self) -> Option<Planned<'a>> {
        let done = &self.done;
        let is_done = |m: &&Model| done.contains(m.name.as_str());
        self.tests.iter_mut().find_map(|(id, open)| {
            let test = open.test.take_if(|_| open.reads.iter().all(is_done))?;
            Some(Planned {
                id: *id,
                test,
                reads: open.reads.clone(),
            })
        })
    }

    /// Whether a test has no outcome yet.
    pub(super) fn has_open(&self) -> bool {
        !self.tests.is_empty()
    }

    /// Whether every test that can hold `model` back has its outcome.
    pub(super) fn is_settled(&self, model: &str) -> bool {
        !self.tests.values().any(|t| t.holds.contains(model))
    }

    /// Whether every test that `model`, which is in `stage`, waits for has its outcome.
    /// It doesn't wait for one that also reads a model of its own stage or a later one:
    /// that would keep it until all of those are built.
    pub(super) fn may_start(&self, model: &str, stage: usize) -> bool {
        let mut earlier = self.tests.values().filter(|t| t.stage <= stage);
        !earlier.any(|t| t.holds.contains(model))
    }

    /// Why `model` is held back, if it is.
    pub(super) fn held(&self, model: &str) -> Option<&str> {
        self.held.get(model).map(|h| h.why.as_str())
    }

    /// Why `model`, which is in `stage`, is not built, if it isn't. Only the tests it waits
    /// for count. Whether another one has failed by now depends on how long each took.
    pub(super) fn keeps_from_building(&self, model: &str, stage: usize) -> Option<&str> {
        let held = self.held.get(model).filter(|h| h.stage <= stage);
        held.map(|h| h.why.as_str())
    }

    pub(super) fn failed_its_tests(&self, model: &str) -> bool {
        self.held.get(model).is_some_and(|h| h.failed)
    }

    pub(super) fn not_built(&mut self, model: &str) {
        self.not_built.insert(model.to_string());
    }

    /// The first of `models` that this run should have built and didn't.
    pub(super) fn first_not_built<'m>(&self, models: &[&'m Model]) -> Option<&'m Model> {
        let mut models = models.iter().copied();
        models.find(|m| self.not_built.contains(&m.name))
    }

    /// Whether this run built one of `models`, all of them done, or found it up to date.
    fn has_built_one(&self, models: &[&Model]) -> bool {
        let mut models = models.iter();
        models.any(|m| self.options.selects(&m.name) && !self.not_built.contains(&m.name))
    }

    /// Report and record what came of a test, and hold back what it says to.
    pub(super) fn record(
        &mut self,
        planned: Planned<'a>,
        outcome: Outcome,
        records: &mut [ModelResult],
    ) {
        let Planned { id, test, reads } = planned;
        let open = self.tests.remove(&id);
        let (stage, only_warns) = open.map_or((0, None), |open| (open.stage, open.only_warns));
        let only_warns = only_warns.map(|why| format!("holds nothing back: {why}"));
        let test = match only_warns {
            Some(_) => test.into_warning(),
            None => test,
        };
        let (label, printed, tables) = (test.label(), test.printed(), test.tables());
        let (kind, name) = match &test {
            Test::Column(case) => ("column", case.name()),
            Test::Sql(test) => ("sql", test.name.clone()),
        };
        let mut result = TestResult {
            kind: kind.to_string(),
            name,
            status: TestStatus::Failed,
            failing_rows: None,
            error: None,
        };
        let mut text = None;
        match outcome {
            Outcome::Ran(failing) => {
                let passed = failing.count() == 0;
                result.status = TestStatus::from_passed(passed);
                result.failing_rows = failing.rows();
                result.error = failing.error();
                let warns = test.severity() == Severity::Warn;
                if passed {
                    self.counts.passed += 1;
                } else {
                    let why = format!("{label}: {}", failing.summary());
                    let mut lines = self::text(test, failing);
                    if let Some(note) = only_warns {
                        lines += &format!("\n    {note}");
                        result.error = Some(note);
                    }
                    text = Some(lines);
                    if warns {
                        self.counts.warned += 1;
                    } else {
                        self.fail(&reads, &tables, &why, stage, records);
                    }
                }
            }
            Outcome::CannotRun(error) => match only_warns {
                Some(note) => {
                    text = Some(format!(
                        "⚠ {printed}  could not run (warn)\n    {error}\n    {note}"
                    ));
                    self.counts.warned += 1;
                    result.error = Some(format!("{error}; {note}"));
                }
                None => {
                    text = Some(format!("✗ {printed}  could not run\n    {error}"));
                    let why = format!("{label} could not run: {error}");
                    self.fail(&reads, &tables, &why, stage, records);
                    result.error = Some(error);
                }
            },
            Outcome::Blocked(why) => {
                // Without one that was built, the line of the model that wasn't says it all.
                if self.has_built_one(&reads) {
                    text = Some(format!("- {printed}  not run: {why}"));
                }
                self.leave_out(why, &mut result);
            }
            Outcome::Unbuilt(why) => {
                text = Some(format!("- {printed}  not run: {why}"));
                self.leave_out(why, &mut result);
            }
        }
        self.options.events.send(Event::Tested {
            result: result.clone(),
            text,
        });
        self.results.push(result);
    }

    fn leave_out(&mut self, why: String, result: &mut TestResult) {
        self.counts.not_run += 1;
        result.status = TestStatus::NotRun;
        result.error = Some(why);
    }

    /// `tables` are those that the test names, and `reads` the models behind them.
    fn fail(
        &mut self,
        reads: &[&'a Model],
        tables: &BTreeSet<String>,
        why: &str,
        stage: usize,
        records: &mut [ModelResult],
    ) {
        self.counts.failed += 1;
        if reads.is_empty() {
            self.hold_readers_of(tables, stage);
        }
        for model in reads.iter().filter(|m| self.options.selects(&m.name)) {
            let earlier = self.held.get(model.name.as_str());
            let stage = earlier.map_or(stage, |h| h.stage.min(stage));
            let why = match earlier.filter(|h| h.failed) {
                Some(earlier) => format!("{}; {why}", earlier.why),
                None => why.to_string(),
            };
            if let Some(r) = records.iter_mut().find(|r| r.name == model.name) {
                r.status = ModelStatus::TestsFailed;
                r.error = Some(why.clone());
                r.error_kind = Some(ErrorKind::TestsFailed);
            }
            let held = Held {
                why,
                failed: true,
                stage,
            };
            self.held.insert(&model.name, held);
        }
        self.hold_readers();
    }

    /// Hold `model` back, unless its own tests or a test of an earlier stage do already.
    fn hold_one(&mut self, model: &'a Model, why: String, stage: usize) {
        let held = self.held.get(model.name.as_str());
        if held.is_none_or(|h| !h.failed && stage < h.stage) {
            let held = Held {
                why,
                failed: false,
                stage,
            };
            self.held.insert(&model.name, held);
        }
    }

    /// Hold back what names one of `sources`.
    fn hold_readers_of(&mut self, sources: &BTreeSet<String>, stage: usize) {
        for model in readers(self.dag, sources) {
            let source = model.sources.iter().find(|s| sources.contains(*s));
            if let Some(source) = source.filter(|_| self.is_made_here(model)) {
                let why = format!("reads '{source}', which failed its tests");
                self.hold_one(model, why, stage);
            }
        }
    }

    /// An unselected table is not: the output it has was made by an earlier run.
    fn is_made_here(&self, model: &Model) -> bool {
        self.options.selects(&model.name) || !model.has_output()
    }

    /// Hold back what is made from the models held back.
    fn hold_readers(&mut self) {
        for model in self.dag.models() {
            if !self.is_made_here(model) {
                continue;
            }
            let deps = model.deps.iter();
            let found = deps
                .filter_map(|dep| Some((dep, self.held.get(dep.as_str())?)))
                .min_by_key(|(_, held)| held.stage);
            if let Some((dep, held)) = found {
                let what = match held.failed {
                    true => "failed its tests",
                    false => "was held back",
                };
                let (why, stage) = (format!("reads '{dep}', which {what}"), held.stage);
                self.hold_one(model, why, stage);
            }
        }
    }

    pub(super) fn counts(&self) -> TestCounts {
        self.counts
    }

    /// The error a run with failed tests ends with.
    pub(super) fn failure(&self) -> Option<String> {
        let (failed, ran) = (self.counts.failed, self.counts.ran());
        (failed > 0).then(|| format!("{failed} of {ran} tests failed"))
    }
}

/// What `pqflow test` prints for a test that failed.
fn text(test: Test, failing: Failing) -> String {
    let lines = match test {
        Test::Column(case) => checks::lines(&[checks::Outcome { case, failing }]),
        Test::Sql(test) => data_tests::lines(&[data_tests::Outcome {
            test,
            result: Ok(failing.count()),
        }]),
    };
    lines.concat()
}

/// The models that name one of `sources`.
fn readers<'a>(dag: &'a Dag, sources: &BTreeSet<String>) -> Vec<&'a Model> {
    let models = dag.models().iter();
    let names_one = |m: &&Model| m.sources.iter().any(|s| sources.contains(s));
    models.filter(names_one).collect()
}

/// Whether a selected model reads one of `sources`, through views too.
fn reads_one(dag: &Dag, options: &RunOptions, sources: &BTreeSet<String>) -> bool {
    let mut selected = dag.models().iter().filter(|m| options.selects(&m.name));
    selected.any(|m| reads(dag, m).sources.iter().any(|s| sources.contains(*s)))
}

/// Every model that `model` is made from.
pub(super) fn made_of<'a>(dag: &'a Dag, model: &'a Model) -> BTreeSet<&'a str> {
    let mut made: BTreeSet<&str> = model.deps.iter().map(String::as_str).collect();
    // From the last model on, so a model comes before those that it reads.
    for earlier in dag.models().iter().rev() {
        if made.contains(earlier.name.as_str()) {
            made.extend(earlier.deps.iter().map(String::as_str));
        }
    }
    made
}

/// `models` and every model made from one of them.
fn made_from<'a>(dag: &'a Dag, models: &[&'a Model]) -> BTreeSet<&'a str> {
    let mut made: BTreeSet<&str> = models.iter().map(|m| m.name.as_str()).collect();
    // In run order, so what a model reads comes before it.
    for model in dag.models() {
        if model.deps.iter().any(|dep| made.contains(dep.as_str())) {
            made.insert(&model.name);
        }
    }
    made
}
