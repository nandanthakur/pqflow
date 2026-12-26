//! The command line. Each command loads the project, calls the module that does the
//! work and prints what it returns; `finish` writes the `--results` file.

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use pqflow::{
    as_of, catalog, checks, compact, compile,
    dag::{Dag, Selector},
    data_tests,
    event::Events,
    gen, inspect, load_project_with, metrics,
    query::Reader,
    report::{Line, Lines},
    results, runner, snapshot, test_select, unit_tests, vars,
};
use results::{Results, TestResult, TestStatus};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime};

#[derive(Parser)]
#[command(name = "pqflow", version, about)]
struct Cli {
    /// Project directory containing pqflow.toml
    #[arg(short, long, default_value = ".")]
    project: PathBuf,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate sample Parquet data into ./data (pure SQL, no Python)
    GenData {
        #[arg(long, default_value_t = 100_000)]
        orders: i64,
        #[arg(long, default_value_t = 1_000)]
        customers: i64,
    },
    /// Run all models in dependency order and write each to Parquet
    Run {
        /// Run only part of the DAG: `model`, `model+` (and everything
        /// downstream), `+model` (and everything upstream) or `+model+`.
        /// Models outside the selection are not rebuilt; their existing outputs are read.
        #[arg(short, long, value_name = "SELECTOR")]
        select: Option<Selector>,
        /// Rebuild incremental models from scratch instead of appending new rows
        #[arg(long)]
        full_refresh: bool,
        /// Print each selected model's physical plan before running it
        #[arg(long)]
        explain: bool,
        /// Print each built model's executed plan with its metrics after it writes
        #[arg(long)]
        analyze: bool,
        /// Run every selected model, even one whose inputs are unchanged since
        /// its last run, and start the run state over. Incremental models still
        /// add to their output: --full-refresh rebuilds them
        #[arg(long)]
        full: bool,
        /// Also rebuild frozen partitions of `refresh` models (compared first,
        /// so unchanged ones keep their files)
        #[arg(long)]
        include_frozen: bool,
        /// Run the tests of the selected models too: a model that fails one is not
        /// published, and the models that read it are not built
        #[arg(long)]
        test: bool,
        /// Most models to build at the same time (default: one per CPU)
        #[arg(short, long, value_name = "N", value_parser = clap::value_parser!(u16).range(1..))]
        jobs: Option<u16>,
        /// Keep running: rerun changed models and everything downstream when
        /// pqflow.toml, a model or a local source changes
        #[arg(short, long, conflicts_with_all = ["select", "full_refresh", "explain", "analyze", "full", "include_frozen", "results"])]
        watch: bool,
        /// Write a JSON account of every model's outcome to FILE (local path)
        #[arg(long, value_name = "FILE", value_parser = local_path)]
        results: Option<PathBuf>,
        /// Set a model variable `$key`, repeatable; typed by its `[vars]` default
        #[arg(long = "vars", value_name = "KEY=VALUE")]
        vars: Vec<String>,
    },
    /// Run an ad-hoc SQL query against sources + built models and print the result
    Query {
        sql: String,
        /// Read each model from its snapshot of this run id where it has one
        #[arg(long, value_name = "RUN_ID")]
        as_of: Option<String>,
        /// Set a model variable `$key`, repeatable; typed by its `[vars]` default
        #[arg(long = "vars", value_name = "KEY=VALUE")]
        vars: Vec<String>,
    },
    /// Restore the newest snapshot of MODEL as its output (see `keep_snapshots`)
    Rollback { model: String },
    /// Run the metric NAME from [metrics.<name>], optionally grouped; `--by` repeats
    Metric {
        name: String,
        /// Group by this dimension (one of the metric's `dimensions`)
        #[arg(long = "by", value_name = "DIMENSION")]
        by: Vec<String>,
    },
    /// Print the models in run order with the tables each one reads
    Dag,
    /// Print JSON describing every source and model
    Catalog,
    /// Print a built output's Parquet layout and the settings it points to
    Inspect {
        model: String,
        /// Print one JSON document instead of text
        #[arg(long)]
        json: bool,
    },
    /// Print each model's reads and optimised plan in run order;
    /// `--substrait` also writes Substrait plans
    Compile {
        #[arg(long)]
        substrait: bool,
        /// Set a model variable `$key`, repeatable; typed by its `[vars]` default
        #[arg(long = "vars", value_name = "KEY=VALUE")]
        vars: Vec<String>,
    },
    /// Rewrite directory outputs (partitioned or incremental) into fewer files;
    /// all of them, or just MODEL
    Compact { model: Option<String> },
    /// Run the unit tests in [unit_tests.<name>], then the column checks in [tests.<table>]
    /// and the SQL tests in data_tests/ against built models and sources
    Test {
        /// Run only the `[unit_tests.<name>]` cases
        #[arg(long)]
        unit: bool,
        /// Run only the tests of part of the DAG: `model`, `model+` (and everything
        /// downstream), `+model` (and everything upstream) or `+model+`.
        /// The tests of the sources those models read run too.
        #[arg(short, long, value_name = "SELECTOR")]
        select: Option<Selector>,
        /// Set a model variable `$key`, repeatable; typed by its `[vars]` default
        #[arg(long = "vars", value_name = "KEY=VALUE")]
        vars: Vec<String>,
        /// Write a JSON account of every test's outcome to FILE (local path)
        #[arg(long, value_name = "FILE", value_parser = local_path)]
        results: Option<PathBuf>,
    },
}

fn local_path(value: &str) -> Result<PathBuf, String> {
    results::check_path(value)?;
    Ok(PathBuf::from(value))
}

/// Write the results file, if asked for, after `result` is known. A failed
/// write never hides the command's own error.
fn finish(
    path: Option<&Path>,
    result: Result<()>,
    results: impl FnOnce(Option<String>) -> Results,
) -> Result<()> {
    let Some(path) = path else { return result };
    let error = result.as_ref().err().map(|e| format!("{e:#}"));
    let written = results::write(path, &results(error));
    match (result, written) {
        (Err(e), Err(w)) => Err(e.context(format!(
            "and could not write results file {}: {w:#}",
            path.display()
        ))),
        (Ok(()), Err(w)) => bail!("could not write results file {}: {w:#}", path.display()),
        (result, Ok(())) => result,
    }
}

/// Events that are printed as they come.
fn printed() -> Events {
    let lines = Lines::default();
    Events::to(move |event| match lines.line(&event) {
        Some(Line::Out(text)) => println!("{text}"),
        Some(Line::Err(text)) => eprintln!("{text}"),
        None => {}
    })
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
        failing_rows: Some(o.failing_rows as u64),
        error: None,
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

/// The SQL tests `pqflow run` runs: none without `--test`.
fn tests_of_run(project: &Path, test: bool) -> Result<Vec<data_tests::SqlTest>> {
    match test {
        true => data_tests::load(project),
        false => Ok(Vec::new()),
    }
}

/// Warn about each `--vars` key that no model and none of `sql_tests` uses.
fn warn_unused_vars(
    vars: &[String],
    dag: &Dag,
    sql_tests: &[data_tests::SqlTest],
    events: &Events,
) {
    let in_a_test = |arg: &str| {
        let key = arg.split_once('=').map_or(arg, |(key, _)| key);
        sql_tests
            .iter()
            .any(|t| t.variables.iter().any(|v| v == key))
    };
    let model_vars: Vec<String> = vars.iter().filter(|a| !in_a_test(a)).cloned().collect();
    vars::warn_unused(&model_vars, dag, None, events);
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let project = cli.project.as_path();
    let events = printed();
    match cli.cmd {
        Cmd::GenData { orders, customers } => {
            for file in gen::generate(project, orders, customers).await? {
                println!("wrote {} ({} rows)", file.path.display(), file.rows);
            }
            Ok(())
        }
        Cmd::Run {
            select,
            full_refresh,
            explain,
            analyze,
            full,
            include_frozen,
            test,
            jobs,
            watch,
            results,
            vars,
        } => {
            let jobs = jobs.map_or(0, usize::from);
            if watch {
                // A broken pqflow.toml is tolerated at start, bad `--vars` are not.
                if let Ok(cfg) = pqflow::config::Config::load(project, &events) {
                    vars::resolve(&vars::from_config(&cfg.vars)?, &vars)?;
                }
                if let Ok((_, dag)) = load_project_with(project, &vars, &events) {
                    warn_unused_vars(&vars, &dag, &tests_of_run(project, test)?, &events);
                }
                return pqflow::watch::watch(project, jobs, test, &vars, &events).await;
            }
            let started = (SystemTime::now(), Instant::now());
            let (cfg, dag) = load_project_with(project, &vars, &events)?;
            warn_unused_vars(&vars, &dag, &tests_of_run(project, test)?, &events);
            let mut records = Vec::new();
            let mut tests = Vec::new();
            let result = async {
                let selected = select.map(|s| dag.select(&s)).transpose()?;
                let options = runner::RunOptions {
                    selected: selected.as_ref(),
                    full_refresh,
                    explain,
                    jobs,
                    skip_up_to_date: !full,
                    reset_state: full,
                    include_frozen,
                    now: None,
                    analyze,
                    test,
                    events: events.clone(),
                    stop: None,
                };
                runner::run_recorded(project, &cfg, &dag, &options, &mut records, &mut tests)
                    .await?;
                Ok(())
            }
            .await;
            finish(results.as_deref(), result, |error| {
                let tests = test.then_some(tests);
                Results::run(started.0, started.1.elapsed(), error, records, tests)
            })
        }
        Cmd::Query { sql, as_of, vars } => {
            let (cfg, dag) = load_project_with(project, &vars, &events)?;
            vars::warn_unused(&vars, &dag, Some(&sql), &events);
            match as_of {
                Some(run_id) => as_of::query_as_of(project, &cfg, &dag, &run_id, &sql).await,
                None => runner::query(project, &cfg, &dag, &sql).await,
            }
        }
        Cmd::Rollback { model } => {
            let (cfg, dag) = load_project_with(project, &[], &events)?;
            snapshot::rollback(project, &cfg, &dag, &model, &events).await?;
            Ok(())
        }
        Cmd::Metric { name, by } => {
            let (cfg, dag) = load_project_with(project, &[], &events)?;
            metrics::run(project, &cfg, &dag, &name, &by).await
        }
        Cmd::Dag => {
            let (_, dag) = load_project_with(project, &[], &events)?;
            print!("{}", runner::render_dag(&dag));
            Ok(())
        }
        Cmd::Catalog => {
            let (cfg, dag) = load_project_with(project, &[], &events)?;
            let catalog = catalog::catalog(project, &cfg, &dag).await?;
            println!("{}", catalog::to_json(&catalog)?);
            Ok(())
        }
        Cmd::Inspect { model, json } => {
            let (cfg, dag) = load_project_with(project, &[], &events)?;
            let report = inspect::inspect(project, &cfg, &dag, &model).await?;
            if json {
                println!("{}", inspect::to_json(&report)?);
            } else {
                print!("{}", inspect::render(&report));
            }
            Ok(())
        }
        Cmd::Compile { substrait, vars } => {
            let (_, dag) = load_project_with(project, &vars, &events)?;
            vars::warn_unused(&vars, &dag, None, &events);
            let report = compile::compile_with(project, substrait, &vars).await?;
            print!("{}", report.text);
            if report.failed > 0 {
                bail!("{} of {} models failed", report.failed, report.total);
            }
            Ok(())
        }
        Cmd::Compact { model } => {
            let (cfg, dag) = load_project_with(project, &[], &events)?;
            compact::compact(project, &cfg, &dag, model.as_deref(), &events).await?;
            Ok(())
        }
        Cmd::Test {
            unit,
            select,
            vars,
            results,
        } => {
            let started = (SystemTime::now(), Instant::now());
            let (cfg, dag) = load_project_with(project, &vars, &events)?;
            let sql_tests = match unit {
                true => Vec::new(),
                false => data_tests::load(project)?,
            };
            warn_unused_vars(&vars, &dag, &sql_tests, &events);
            let mut tests = Vec::new();
            let result = async {
                let Some(selector) = select else {
                    return run_tests(project, &cfg, &dag, unit, sql_tests, &mut tests).await;
                };
                let selected = dag.select(&selector)?;
                let (cfg, sql_tests) = test_select::narrow(cfg, sql_tests, &dag, &selected);
                if test_select::is_empty(&cfg, &sql_tests, unit) {
                    println!("no tests selected");
                    return Ok(());
                }
                run_tests(project, &cfg, &dag, unit, sql_tests, &mut tests).await
            }
            .await;
            finish(results.as_deref(), result, |error| {
                Results::test(started.0, started.1.elapsed(), error, tests)
            })
        }
    }
}

/// Run the unit tests, then (unless `unit`) freshness, column checks and
/// `sql_tests`, printing each group and recording its entries in `tests` as it finishes.
async fn run_tests(
    project: &Path,
    cfg: &pqflow::config::Config,
    dag: &Dag,
    unit: bool,
    sql_tests: Vec<data_tests::SqlTest>,
    tests: &mut Vec<TestResult>,
) -> Result<()> {
    let units = unit_tests::run(project, cfg, dag).await?;
    tests.extend(units.iter().map(unit_result));
    if unit && units.is_empty() {
        println!("no unit tests defined");
        return Ok(());
    }
    print!("{}", unit_tests::report(&units));
    let mut warned = 0;
    let mut total = units.len();
    let mut failed = units.iter().filter(|o| !o.passed()).count();
    if !unit {
        let fresh = checks::run_freshness(project, cfg, SystemTime::now()).await?;
        tests.extend(fresh.iter().map(freshness_result));
        // Shared, so that no source is opened twice.
        let mut reader = Reader::new(project, cfg, dag);
        let outcomes = checks::run_with(&mut reader).await?;
        tests.extend(outcomes.iter().map(column_result));
        print!("{}", checks::full_report(&fresh, &outcomes));
        let sql = data_tests::run_with(&mut reader, sql_tests).await?;
        tests.extend(sql.iter().map(sql_result));
        print!("{}", data_tests::report(&sql));
        total += fresh.len() + outcomes.len() + sql.len();
        warned = outcomes.iter().filter(|o| o.is_warning()).count()
            + sql.iter().filter(|o| o.is_warning()).count();
        failed += fresh.iter().filter(|o| !o.passed()).count()
            + outcomes
                .iter()
                .filter(|o| !o.passed() && !o.is_warning())
                .count()
            + sql
                .iter()
                .filter(|o| !o.passed() && !o.is_warning())
                .count();
    }
    let warnings = match warned {
        0 => String::new(),
        1 => ", 1 warning".to_string(),
        w => format!(", {w} warnings"),
    };
    if failed > 0 {
        bail!("{failed} of {total} tests failed{warnings}");
    }
    println!("all {total} tests passed{warnings}");
    Ok(())
}
