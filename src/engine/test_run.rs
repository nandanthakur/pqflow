//! `pqflow test`: the unit tests, then source freshness, the column checks and the SQL tests.
//! Each group is reported when all of it is done, as its lines are aligned.

use crate::engine::checks;
use crate::engine::data_tests::{self, SqlTest};
use crate::engine::freshness;
use crate::engine::query::Reader;
use crate::engine::test_select::{is_empty, narrow};
use crate::engine::unit_tests;
use crate::events::event::{Event, Events};
use crate::events::outcomes::{TestCounts, TestResult, TestStatus};
use crate::inputs::work::Work;
use crate::project::loaded::Loaded;
use crate::util::errors::ErrorKind;
use anyhow::{anyhow, Result};
use std::collections::BTreeSet;
use std::time::SystemTime;

/// Run the unit tests and, unless `unit`, the others with `sql_tests`; of all of them only
/// those that belong to the models `selected`, if given. What came of each is in `results`,
/// also when this fails: because a test did, or because the tests could not run.
pub async fn run(
    loaded: &Loaded,
    (unit, selected): (bool, Option<&BTreeSet<String>>),
    sql_tests: Vec<SqlTest>,
    results: &mut Vec<TestResult>,
    events: &Events,
) -> Result<()> {
    let tally = Tally {
        results,
        events,
        counts: TestCounts::default(),
    };
    let Some(selected) = selected else {
        return run_all(&Work::on(loaded), unit, sql_tests, tally).await;
    };
    let (loaded, sql_tests) = narrow(loaded, sql_tests, selected);
    if is_empty(loaded.config(), &sql_tests, unit) {
        let why = "no tests selected".to_string();
        events.send(Event::NoTests { why });
        return Ok(());
    }
    run_all(&Work::on(&loaded), unit, sql_tests, tally).await
}

async fn run_all(
    work: &Work<'_>,
    unit: bool,
    sql_tests: Vec<SqlTest>,
    mut tally: Tally<'_>,
) -> Result<()> {
    let units = unit_tests::run(work).await?;
    if unit && units.is_empty() {
        let why = "no unit tests defined".to_string();
        tally.events.send(Event::NoTests { why });
        return Ok(());
    }
    for (o, text) in units.iter().zip(unit_tests::lines(&units)) {
        tally.add(unit_result(o), false, text);
    }
    if !unit {
        let now = SystemTime::now();
        let files = checks::run_freshness(work, now).await?;
        tally.freshness(&files);
        // Shared, so that no source is opened twice.
        let mut reader = Reader::new(work);
        // After the files, which are reported also when a server can't be reached.
        tally.freshness(&freshness::run(&mut reader, now).await?);
        let columns = checks::run_with(&mut reader).await?;
        for (o, text) in columns.iter().zip(checks::lines(&columns)) {
            tally.add(column_result(o), o.is_warning(), text);
        }
        let sql = data_tests::run_with(&mut reader, sql_tests).await?;
        for (o, text) in sql.iter().zip(data_tests::lines(&sql)) {
            tally.add(sql_result(o), o.is_warning(), text);
        }
    }
    let counts = tally.counts;
    tally.events.send(Event::TestsFinished(counts));
    if counts.failed > 0 {
        let (failed, ran) = (counts.failed, counts.ran());
        let error = anyhow!("{failed} of {ran} tests failed{}", counts.warnings());
        return Err(ErrorKind::TestsFailed.error(error));
    }
    Ok(())
}

/// Counts and reports the tests as they are done.
struct Tally<'a> {
    results: &'a mut Vec<TestResult>,
    events: &'a Events,
    counts: TestCounts,
}

impl Tally<'_> {
    fn freshness(&mut self, outcomes: &[checks::FreshnessOutcome]) {
        for (o, text) in outcomes.iter().zip(checks::freshness_lines(outcomes)) {
            self.add(freshness_result(o), false, text);
        }
    }

    /// `is_warning` is for a test that found rows and has the severity `warn`.
    fn add(&mut self, result: TestResult, is_warning: bool, text: String) {
        match (result.status, is_warning) {
            (TestStatus::Passed, _) => self.counts.passed += 1,
            (_, true) => self.counts.warned += 1,
            (_, false) => self.counts.failed += 1,
        }
        self.results.push(result.clone());
        let text = Some(text);
        self.events.send(Event::Tested { result, text });
    }
}

fn unit_result(o: &unit_tests::Outcome) -> TestResult {
    TestResult {
        kind: "unit".to_string(),
        name: o.name.clone(),
        status: TestStatus::from_passed(o.passed()),
        failing_rows: None,
        error: o.failure.clone(),
    }
}

fn freshness_result(o: &checks::FreshnessOutcome) -> TestResult {
    TestResult {
        kind: "freshness".to_string(),
        name: o.source.clone(),
        status: TestStatus::from_passed(o.passed()),
        failing_rows: None,
        error: (!o.passed()).then(|| o.detail()),
    }
}

fn column_result(o: &checks::Outcome) -> TestResult {
    TestResult {
        kind: "column".to_string(),
        name: o.case.name(),
        status: TestStatus::from_passed(o.passed()),
        failing_rows: o.failing.rows(),
        error: o.failing.error(),
    }
}

fn sql_result(o: &data_tests::Outcome) -> TestResult {
    TestResult {
        kind: "sql".to_string(),
        name: o.test.name.clone(),
        status: TestStatus::from_passed(o.passed()),
        failing_rows: o.result.as_ref().ok().map(|rows| *rows as u64),
        error: o.result.as_ref().err().cloned(),
    }
}
