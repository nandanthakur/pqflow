//! `pqflow run --test`: which test runs after which stage, and what a failure holds back.
//!
//! A test runs after the last stage with a model it reads, looking through views. When it
//! fails, the selected models it reads are held back, and so is what is made from them. A
//! model that is held back is not published, nor built if its stage is still to come. A
//! publish therefore waits for the tests of the model and of all it is made from.
//!
//! The run state knows nothing of tests: a model that is up to date is tested again.

use crate::engine::checks::{self, ensure_readable, Case};
use crate::engine::data_tests::{self, SqlTest};
use crate::engine::runner::RunOptions;
use crate::events::event::Event;
use crate::events::outcomes::{ModelResult, ModelStatus, TestCounts, TestResult, TestStatus};
use crate::project::config::Severity;
use crate::project::dag::{models_read, Dag, Model};
use crate::project::loaded::Loaded;
use crate::util::errors::ErrorKind;
use anyhow::{bail, Result};
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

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

    /// The rows it returns; what it reads is registered on `ctx`.
    pub(super) async fn failing_rows(
        &self,
        ctx: &SessionContext,
        loaded: &Loaded,
    ) -> Result<usize> {
        match self {
            Test::Column(case) => {
                for model in case.tables().iter().filter_map(|t| loaded.dag().get(t)) {
                    ensure_readable(ctx, loaded.dag(), model).await?;
                }
                checks::failing_rows(ctx, case).await
            }
            Test::Sql(test) => data_tests::failing_rows(ctx, loaded, test).await,
        }
    }
}

pub(super) struct Planned<'a> {
    pub(super) test: Test,
    /// The models it reads, views and what is behind them included, in run order.
    pub(super) reads: Vec<&'a Model>,
    /// The stage it runs after.
    after: usize,
}

pub(super) enum Outcome {
    Rows(usize),
    /// Counts as a failure.
    CannotRun(String),
    /// A model it reads was not built in this run.
    Blocked(String),
    /// A model it reads is not selected and was never built. Holds nothing back.
    Unbuilt(String),
}

struct Held {
    why: String,
    /// Its own tests failed.
    failed: bool,
}

/// The tests of one run and what they have held back so far.
pub(super) struct Gate<'a> {
    dag: &'a Dag,
    options: &'a RunOptions<'a>,
    tests: Vec<Planned<'a>>,
    /// The stage after which nothing can hold a model back any more.
    settled: BTreeMap<&'a str, usize>,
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
        let sql_tests = data_tests::load(loaded.files())?;
        for test in &sql_tests {
            if let Some(reason) = &test.invalid {
                bail!("{}: {reason}; nothing was built", test.path());
            }
        }
        let columns = checks::cases(loaded.config())
            .into_iter()
            .filter(|c| loaded.dag().get(&c.table).is_some() && options.selects(&c.table))
            .map(Test::Column);
        let stages: BTreeMap<&str, usize> = loaded
            .dag()
            .stages()
            .iter()
            .enumerate()
            .flat_map(|(n, models)| models.iter().map(move |m| (m.name.as_str(), n)))
            .collect();
        let tests: Vec<Planned> = columns
            .chain(sql_tests.into_iter().map(Test::Sql))
            .map(|test| {
                let reads = models_read(loaded.dag(), &test.tables());
                let after = reads.iter().map(|m| stages[m.name.as_str()]).max();
                Planned {
                    test,
                    reads,
                    after: after.unwrap_or(0),
                }
            })
            .filter(|t| t.reads.iter().any(|m| options.selects(&m.name)))
            .collect();
        Ok(Self {
            settled: settled(loaded.dag(), &tests),
            dag: loaded.dag(),
            options,
            tests,
            held: BTreeMap::new(),
            not_built: BTreeSet::new(),
            results,
            counts: TestCounts::default(),
        })
    }

    /// Take the tests that run after `stage`.
    pub(super) fn due(&mut self, stage: usize) -> Vec<Planned<'a>> {
        let (due, later) = std::mem::take(&mut self.tests)
            .into_iter()
            .partition(|t| t.after == stage);
        self.tests = later;
        due
    }

    pub(super) fn is_settled(&self, model: &str, stage: usize) -> bool {
        self.settled.get(model).is_none_or(|after| *after <= stage)
    }

    /// Why `model` is held back, if it is.
    pub(super) fn held(&self, model: &str) -> Option<&str> {
        self.held.get(model).map(|h| h.why.as_str())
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

    /// Report and record what came of a test, and hold back what it says to.
    pub(super) fn record(
        &mut self,
        planned: Planned<'a>,
        outcome: Outcome,
        records: &mut [ModelResult],
    ) {
        let Planned { test, reads, .. } = planned;
        let (label, printed) = (test.label(), test.printed());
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
            Outcome::Rows(rows) => {
                result.status = TestStatus::from_passed(rows == 0);
                result.failing_rows = Some(rows as u64);
                let warns = test.severity() == Severity::Warn;
                if rows == 0 {
                    self.counts.passed += 1;
                } else {
                    text = Some(self::text(test, rows));
                    if warns {
                        self.counts.warned += 1;
                    } else {
                        let noun = if rows == 1 { "row" } else { "rows" };
                        self.fail(&reads, &format!("{label}: {rows} failing {noun}"), records);
                    }
                }
            }
            Outcome::CannotRun(error) => {
                text = Some(format!("✗ {printed}  could not run\n    {error}"));
                self.fail(&reads, &format!("{label} could not run: {error}"), records);
                result.error = Some(error);
            }
            Outcome::Blocked(why) => {
                // No text: the line of the model that was not built says it.
                self.hold(&reads, &format!("{label} did not run: {why}"));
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

    fn fail(&mut self, reads: &[&'a Model], why: &str, records: &mut [ModelResult]) {
        self.counts.failed += 1;
        for model in reads.iter().filter(|m| self.options.selects(&m.name)) {
            let earlier = self.held.get(model.name.as_str()).filter(|h| h.failed);
            let why = match earlier {
                Some(earlier) => format!("{}; {why}", earlier.why),
                None => why.to_string(),
            };
            if let Some(r) = records.iter_mut().find(|r| r.name == model.name) {
                r.status = ModelStatus::TestsFailed;
                r.error = Some(why.clone());
                r.error_kind = Some(ErrorKind::TestsFailed);
            }
            self.held.insert(&model.name, Held { why, failed: true });
        }
        self.hold_readers();
    }

    fn hold(&mut self, reads: &[&'a Model], why: &str) {
        for model in reads.iter().filter(|m| self.options.selects(&m.name)) {
            self.held.entry(&model.name).or_insert_with(|| Held {
                why: why.to_string(),
                failed: false,
            });
        }
        self.hold_readers();
    }

    /// Hold back what is made from the models held back. An unselected table is not: the
    /// output it has was made by an earlier run.
    fn hold_readers(&mut self) {
        for model in self.dag.models() {
            let made_here = self.options.selects(&model.name) || !model.has_output();
            if !made_here || self.held.contains_key(model.name.as_str()) {
                continue;
            }
            let found = model
                .deps
                .iter()
                .find_map(|dep| Some((dep, self.held.get(dep.as_str())?)));
            if let Some((dep, held)) = found {
                let what = match held.failed {
                    true => "failed its tests",
                    false => "was held back",
                };
                let why = format!("reads '{dep}', which {what}");
                self.held.insert(&model.name, Held { why, failed: false });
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

/// What `pqflow test` prints for a test that found rows.
fn text(test: Test, rows: usize) -> String {
    let lines = match test {
        Test::Column(case) => checks::lines(&[checks::Outcome {
            case,
            failing_rows: rows,
        }]),
        Test::Sql(test) => data_tests::lines(&[data_tests::Outcome {
            test,
            result: Ok(rows),
        }]),
    };
    lines.concat()
}

/// For each model, the last stage after which a test of it, or of a model it is made
/// from, runs; at least its own.
fn settled<'a>(dag: &'a Dag, tests: &[Planned<'a>]) -> BTreeMap<&'a str, usize> {
    let mut settled: BTreeMap<&str, usize> = BTreeMap::new();
    for test in tests {
        for model in &test.reads {
            let after = settled.entry(&model.name).or_default();
            *after = test.after.max(*after);
        }
    }
    for (stage, models) in dag.stages().into_iter().enumerate() {
        for model in models {
            let inputs = model.deps.iter().filter_map(|d| settled.get(d.as_str()));
            let own = settled.get(model.name.as_str());
            let after = inputs.chain(own).copied().max().unwrap_or(0).max(stage);
            settled.insert(&model.name, after);
        }
    }
    settled
}
