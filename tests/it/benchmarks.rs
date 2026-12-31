//! How long runs take, for comparing pqflow before and after a change by hand:
//! `scripts/bench.sh` prints the table. Never a check, as times differ between machines.
//! What can be counted exactly is tested in `remote_requests.rs`.

use crate::common::fake_store::FakeStore;
use crate::common::TempProject;
use datafusion::prelude::*;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

const RUNS: usize = 5;
const ROWS: u64 = 2_000_000;
const DAYS: u64 = 90;

/// Print to the terminal, also while the test harness captures what a run prints.
fn say(line: &str) {
    writeln!(std::io::stderr(), "{line}").unwrap();
}

/// The times of one case.
#[derive(Default)]
struct Times(Vec<Duration>);

impl Times {
    fn print(mut self, case: &str) {
        self.0.sort();
        let ms = |i: usize| self.0[i].as_millis();
        let (median, last) = (self.0.len() / 2, self.0.len() - 1);
        say(&format!(
            "| {case:<58} | {:>6} ms | {:>6} to {:>6} ms |",
            ms(median),
            ms(0),
            ms(last)
        ));
    }
}

/// `rows` events over `days` days from 2026-01-01, the same ones every time but for
/// `amount`, which `version` changes in every row.
async fn write_events(file: &Path, rows: u64, days: u64, version: u64) {
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(file);
    let sql = format!(
        "COPY (SELECT value AS id, DATE '2026-01-01' + CAST(value % {days} AS INT) AS day, \
         CAST(DATE '2026-01-01' + CAST(value % {days} AS INT) AS TIMESTAMP) AS ts, \
         (value * 7919) % 100003 + {version} AS amount, \
         'customer ' || CAST((value * 31) % 5000 AS VARCHAR) AS customer \
         FROM range(0, {rows})) TO '{}' STORED AS PARQUET",
        file.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

fn project(output: &str, source: &str) -> TempProject {
    let project = TempProject::new();
    configure(&project, output, source);
    project
}

fn configure(project: &TempProject, output: &str, source: &str) {
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"{output}\"\n[sources]\nevents = \"{source}\"\n"),
    );
}

fn incremental(lookback: u64, settings: &str) -> String {
    format!(
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: partition_by=day\n-- pqflow: lookback={lookback} days\n{settings}\
         SELECT id, ts, amount, customer, day FROM events"
    )
}

/// A run as `pqflow run` does it, and what it built.
async fn run(project: &TempProject, times: &mut Times) -> Vec<ModelStats> {
    let started = Instant::now();
    let loaded = load_project(project.path()).unwrap();
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let built = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    times.0.push(started.elapsed());
    built
}

async fn whole_build() {
    let project = project("out", "data/events.parquet");
    let events = project.path().join("data/events.parquet");
    write_events(&events, ROWS, DAYS, 0).await;
    project.write("models/fct.sql", &incremental(1, ""));
    project.write(
        "models/mart.sql",
        "SELECT customer, SUM(amount) AS amount FROM fct GROUP BY customer",
    );
    let (mut whole, mut nothing) = (Times::default(), Times::default());
    for _ in 0..RUNS {
        let _ = std::fs::remove_dir_all(project.path().join("out"));
        assert_eq!(run(&project, &mut whole).await.len(), 2);
        assert!(run(&project, &mut nothing).await.is_empty());
    }
    whole.print("Whole build: 2M rows, 90 days, and a table that reads them");
    nothing.print("  then nothing to do");
}

/// A table with three checks that put rows into quarantine, next to the same without any.
async fn quarantine() {
    let project = project("out", "data/events.parquet");
    let events = project.path().join("data/events.parquet");
    write_events(&events, ROWS, DAYS, 0).await;
    project.write("models/fct.sql", "SELECT * FROM events");
    let plain = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    let checks = |most: u32| {
        let severity = "severity = \"quarantine\"";
        format!(
            "{plain}[tests.fct]\nid = [{{ check = \"not_null\", {severity} }}]\n\
             amount = [{{ check = {{ range = {{ min = 0, max = {most} }} }}, {severity} }}]\n\
             customer = [{{ check = {{ pattern = \"^customer\" }}, {severity} }}]\n"
        )
    };
    for (case, config) in [
        ("Table of 2M rows, no check", plain.clone()),
        (
            "  three checks for the quarantine, no bad row",
            checks(200_000),
        ),
        ("  the same, half of the rows bad", checks(50_000)),
    ] {
        project.write("pqflow.toml", &config);
        let mut times = Times::default();
        for _ in 0..RUNS {
            let _ = std::fs::remove_dir_all(project.path().join("out"));
            assert_eq!(run(&project, &mut times).await.len(), 1);
        }
        times.print(case);
    }
}

/// `lookback` over all days but the first, when none has changed or all have.
async fn lookback() {
    let project = project("out", "data/events.parquet");
    let events = project.path().join("data/events.parquet");
    let versions = [0, 1].map(|v| project.path().join(format!("versions/{v}.parquet")));
    for (version, file) in (0..).zip(&versions) {
        write_events(file, ROWS, DAYS, version).await;
    }
    std::fs::create_dir_all(events.parent().unwrap()).unwrap();
    for (limit, settings) in [
        ("", ""),
        (", memory_limit 1 GB", "-- pqflow: memory_limit=1GB\n"),
    ] {
        let _ = std::fs::remove_dir_all(project.path().join("out"));
        project.write("models/fct.sql", &incremental(DAYS - 1, settings));
        std::fs::copy(&versions[0], &events).unwrap();
        run(&project, &mut Times::default()).await;
        let (mut same, mut changed) = (Times::default(), Times::default());
        for n in 1..=RUNS {
            // A new time, so the model isn't up to date.
            let file = std::fs::File::options().write(true).open(&events).unwrap();
            file.set_modified(SystemTime::now()).unwrap();
            assert_eq!(run(&project, &mut same).await[0].rows_written, 0);
            std::fs::copy(&versions[n % 2], &events).unwrap();
            assert!(run(&project, &mut changed).await[0].rows_written > ROWS / 2);
        }
        same.print(&format!("Lookback over 89 days, none changed{limit}"));
        changed.print(&format!("Lookback over 89 days, all changed{limit}"));
    }
}

async fn many_files() {
    const FILES: usize = 1000;
    const MODELS: usize = 20;
    let project = project("out", "data/events");
    let first = project.path().join("data/events/0.parquet");
    write_events(&first, 10, 1, 0).await;
    for n in 1..FILES {
        std::fs::copy(&first, first.with_file_name(format!("{n}.parquet"))).unwrap();
    }
    for n in 0..MODELS {
        let sql = format!("SELECT SUM(amount) + {n} AS amount FROM events");
        project.write(&format!("models/m{n}.sql"), &sql);
    }
    let (mut whole, mut nothing) = (Times::default(), Times::default());
    for _ in 0..RUNS {
        let _ = std::fs::remove_dir_all(project.path().join("out"));
        assert_eq!(run(&project, &mut whole).await.len(), MODELS);
        assert!(run(&project, &mut nothing).await.is_empty());
    }
    whole.print("1,000 source files read by 20 models");
    nothing.print("  then nothing to do");
}

async fn slow_store() {
    let store = Arc::new(FakeStore::slow(Duration::from_millis(10)));
    use_store(Scheme::S3, "benchmarks", store);
    let project = project("", "data/events.parquet");
    let events = project.path().join("data/events.parquet");
    project.write("models/fct.sql", &incremental(1, ""));
    project.write("models/mart.sql", "SELECT SUM(amount) AS amount FROM fct");
    let mut times: [Times; 3] = Default::default();
    for n in 0..RUNS {
        configure(
            &project,
            &format!("s3://benchmarks/{n}"),
            "data/events.parquet",
        );
        write_events(&events, DAYS * 10, DAYS, 0).await;
        assert_eq!(run(&project, &mut times[0]).await.len(), 2);
        assert!(run(&project, &mut times[1]).await.is_empty());
        write_events(&events, (DAYS + 1) * 10, DAYS + 1, 0).await;
        assert_eq!(run(&project, &mut times[2]).await.len(), 2);
    }
    let [whole, nothing, day] = times;
    whole.print("Remote output, 10 ms a request: 90 days, whole build");
    nothing.print("  then nothing to do");
    day.print("  then one new day");
}

/// The commit, and whether files were changed since.
fn commit() -> String {
    let git = |args: &[&str]| {
        let out = Command::new("git").args(args).output().unwrap();
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    let changed = !git(&["status", "--porcelain", "--untracked-files=no"]).is_empty();
    let changes = if changed { " with changes" } else { "" };
    format!("{}{changes}", git(&["rev-parse", "--short", "HEAD"]))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes a minute and checks nothing: scripts/bench.sh"]
async fn timings() {
    let build = if cfg!(debug_assertions) {
        "DEBUG build: use scripts/bench.sh"
    } else {
        "release build"
    };
    let cpus = std::thread::available_parallelism().unwrap();
    say(&format!(
        "\ncommit {}, {cpus} CPUs, {build}, {RUNS} runs of each\n",
        commit()
    ));
    say(&format!(
        "| {:<58} | {:>9} | {:>19} |",
        "Case", "Median", "Range"
    ));
    say(&format!("|{:-<60}|{:->11}|{:->21}|", "", ":", ":"));
    whole_build().await;
    quarantine().await;
    lookback().await;
    many_files().await;
    slow_store().await;
}
