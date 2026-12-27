//! The command line, on the public interface of the library alone: each command loads the
//! project, calls the method for it and prints. Only this file prints.

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use pqflow::event::{Line, Lines};
use pqflow::results::{self, Results};
use pqflow::{catalog, inspect, sample};
use pqflow::{Failed, Loader, Project, RunOptions, Selector, TestOptions, WatchOptions};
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
    let kind = result.as_ref().err().map(pqflow::kind);
    let written = results::write(path, &results(error).with_error_kind(kind));
    match (result, written) {
        (Err(e), Err(w)) => Err(e.context(format!(
            "and could not write results file {}: {w:#}",
            path.display()
        ))),
        (Ok(()), Err(w)) => bail!("could not write results file {}: {w:#}", path.display()),
        (result, Ok(())) => result,
    }
}

/// The project at `path`, whose events are printed as they come.
fn printed(path: &Path, vars: Vec<String>) -> Loader {
    let lines = Lines::default();
    Project::loader(path)
        .vars(vars)
        .on_event(move |event| match lines.line(&event) {
            Some(Line::Out(text)) => println!("{text}"),
            Some(Line::Err(text)) => eprintln!("{text}"),
            None => {}
        })
}

/// What a command reports whether or not it failed, and its error.
fn parts<R>(result: Result<R, Failed<R>>) -> (Result<()>, R) {
    match result {
        Ok(report) => (Ok(()), report),
        Err(failed) => (Err(failed.error), *failed.report),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let path = cli.project.as_path();
    let load = || printed(path, Vec::new()).load();
    match cli.cmd {
        Cmd::GenData { orders, customers } => {
            for file in sample::generate(path, orders, customers).await? {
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
            let loader = printed(path, vars);
            let jobs = jobs.map_or(0, usize::from);
            if watch {
                let mut options = WatchOptions::default();
                options.jobs = jobs;
                options.test = test;
                match loader.watch(&options).await? {}
            }
            let started = (SystemTime::now(), Instant::now());
            let project = loader.load()?;
            let mut options = RunOptions::default();
            options.select = select;
            options.full = full;
            options.full_refresh = full_refresh;
            options.include_frozen = include_frozen;
            options.test = test;
            options.jobs = jobs;
            options.explain = explain;
            options.analyze = analyze;
            let (result, report) = parts(project.run(&options).await);
            finish(results.as_deref(), result, |error| {
                let elapsed = started.1.elapsed();
                Results::run(started.0, elapsed, error, report.models, report.tests)
            })
        }
        Cmd::Query { sql, as_of, vars } => {
            let project = printed(path, vars).load()?;
            let rows = match as_of {
                Some(run_id) => project.query_as_of(&run_id, &sql).await?,
                None => project.query(&sql).await?,
            };
            println!("{}", rows.to_string().await?);
            Ok(())
        }
        Cmd::Rollback { model } => {
            load()?.rollback(&model).await?;
            Ok(())
        }
        Cmd::Metric { name, by } => {
            let rows = load()?.metric(&name, &by).await?;
            println!("{}", rows.to_string().await?);
            Ok(())
        }
        Cmd::Dag => {
            print!("{}", load()?.render_dag());
            Ok(())
        }
        Cmd::Catalog => {
            println!("{}", catalog::to_json(&load()?.catalog().await?)?);
            Ok(())
        }
        Cmd::Inspect { model, json } => {
            let report = load()?.inspect(&model).await?;
            if json {
                println!("{}", inspect::to_json(&report)?);
            } else {
                print!("{}", inspect::render(&report));
            }
            Ok(())
        }
        Cmd::Compile { substrait, vars } => {
            let report = printed(path, vars).load()?.compile(substrait).await?;
            print!("{}", report.text);
            if report.failed > 0 {
                bail!("{} of {} models failed", report.failed, report.total);
            }
            Ok(())
        }
        Cmd::Compact { model } => {
            load()?.compact(model.as_deref()).await?;
            Ok(())
        }
        Cmd::Test {
            unit,
            select,
            vars,
            results,
        } => {
            let started = (SystemTime::now(), Instant::now());
            let project = printed(path, vars).load()?;
            let mut options = TestOptions::default();
            options.select = select;
            options.unit = unit;
            let (result, report) = parts(project.test(&options).await);
            finish(results.as_deref(), result, |error| {
                Results::test(started.0, started.1.elapsed(), error, report.tests)
            })
        }
    }
}
