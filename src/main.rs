//! The command line, on the public interface of the library alone: each command loads the
//! project, calls the method for it and prints. Only this file prints.

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use pqflow::event::{self, Line, Lines};
use pqflow::results::{self, Results};
use pqflow::{catalog, inspect, sample};
use pqflow::{ErrorKind, Failed, Loader, Project, RunOptions, Selector, TestOptions, WatchOptions};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
        /// `model` can also be `tag:<tag>`, or `path:<folder>` for a folder in models/.
        /// Models outside the selection are not rebuilt; their existing outputs are read.
        #[arg(short, long, value_name = "SELECTOR")]
        select: Option<Selector>,
        /// Rebuild incremental models from scratch instead of appending new rows, except
        /// those with `full_refresh = false`
        #[arg(long)]
        full_refresh: bool,
        /// Only print what a run would do with each model, and why. Nothing is built or
        /// written, and no source is opened
        #[arg(long, conflicts_with_all = ["watch", "explain", "analyze", "results", "openlineage"])]
        dry_run: bool,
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
        /// Run the tests of the selected models and of the sources they read too: a model that
        /// fails one is not published, and the models that read it or the source are not built
        #[arg(long)]
        test: bool,
        /// After a failure, still build the models that don't read the source or the model
        /// that failed. The run then ends with an error as well
        #[arg(long)]
        keep_going: bool,
        /// Read the models that haven't changed from this other output_dir, such as that of
        /// production, instead of building them. Nothing is written there
        #[arg(long, value_name = "OUTPUT_DIR")]
        defer: Option<String>,
        /// Read only the rows of this length before the newest one of each source, such as "3 days".
        /// Needs an output_dir of its own, and publishes nothing
        #[arg(long, value_name = "LENGTH", conflicts_with = "defer")]
        sample: Option<String>,
        /// Publish nothing. What is built waits for a run without this
        #[arg(long)]
        no_publish: bool,
        /// If another command writes to the output_dir, wait this long for it, such as
        /// "10 minutes", instead of failing at once
        #[arg(long, value_name = "LENGTH", conflicts_with = "dry_run")]
        wait: Option<String>,
        /// Most models to build at the same time (default: one per CPU)
        #[arg(short, long, value_name = "N", value_parser = clap::value_parser!(u16).range(1..))]
        jobs: Option<u16>,
        /// Keep running: rerun changed models and everything downstream when
        /// pqflow.toml, a model or a local source changes
        #[arg(short, long, conflicts_with_all = ["select", "full_refresh", "explain", "analyze", "full", "include_frozen", "keep_going", "defer", "sample", "no_publish", "wait", "results", "openlineage"])]
        watch: bool,
        /// Write a JSON account of every model's outcome to FILE (local path)
        #[arg(long, value_name = "FILE", value_parser = local_path)]
        results: Option<PathBuf>,
        /// Write a line of JSON to FILE (local path) for each thing that happens, as it
        /// happens; `-` is standard output, and what is printed then goes to standard error
        #[arg(long, value_name = "FILE", value_parser = events_path)]
        events: Option<PathBuf>,
        /// Tell a data catalogue what each model reads and writes, as OpenLineage events: in FILE
        /// (local path), a line for each, or sent to URL
        #[arg(long, value_name = "FILE|URL")]
        openlineage: Option<String>,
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
    /// Show how the output of MODEL differs from the one in OUTPUT_DIR, that of another run of
    /// the project
    Diff {
        model: String,
        output_dir: String,
        /// End with exit code 1 if there is a difference
        #[arg(long)]
        exit_code: bool,
    },
    /// Restore the newest snapshot of MODEL as its output (see `keep_snapshots`)
    Rollback { model: String },
    /// Give the output of OLD, a model that is no longer in the project, to the model NEW, with
    /// its snapshots and its rows in quarantine
    Rename {
        old: String,
        new: String,
        /// Delete the output that NEW has by now, with its snapshots and its rows in quarantine
        #[arg(long)]
        replace: bool,
    },
    /// List what models that are no longer in the project have left: outputs, snapshots, rows in
    /// quarantine and published tables. Also lists the tables that a model isn't published to any
    /// more. Removes nothing without --yes
    Clean {
        /// Delete the files in the output directory
        #[arg(long)]
        yes: bool,
        /// With --yes, also drop the tables that the models were published to
        #[arg(long, requires = "yes")]
        tables: bool,
    },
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
    Compact {
        model: Option<String>,
        /// Write a line of JSON to FILE (local path) for each thing that happens, as it
        /// happens; `-` is standard output, and what is printed then goes to standard error
        #[arg(long, value_name = "FILE", value_parser = events_path)]
        events: Option<PathBuf>,
    },
    /// Run the unit tests in [unit_tests.<name>], then the column checks in [tests.<table>]
    /// and the SQL tests in data_tests/ against built models and sources
    Test {
        /// Run only the `[unit_tests.<name>]` cases
        #[arg(long)]
        unit: bool,
        /// Run only the tests of part of the DAG: `model`, `model+` (and everything
        /// downstream), `+model` (and everything upstream) or `+model+`.
        /// `model` can also be `tag:<tag>`, or `path:<folder>` for a folder in models/.
        /// The tests of the sources those models read run too.
        #[arg(short, long, value_name = "SELECTOR")]
        select: Option<Selector>,
        /// Set a model variable `$key`, repeatable; typed by its `[vars]` default
        #[arg(long = "vars", value_name = "KEY=VALUE")]
        vars: Vec<String>,
        /// Write a JSON account of every test's outcome to FILE (local path)
        #[arg(long, value_name = "FILE", value_parser = local_path)]
        results: Option<PathBuf>,
        /// Write a line of JSON to FILE (local path) for each thing that happens, as it
        /// happens; `-` is standard output, and what is printed then goes to standard error
        #[arg(long, value_name = "FILE", value_parser = events_path)]
        events: Option<PathBuf>,
    },
}

/// As a file name it is the standard output.
const STANDARD_OUTPUT: &str = "-";

fn events_path(value: &str) -> Result<PathBuf, String> {
    match value {
        STANDARD_OUTPUT => Ok(PathBuf::from(value)),
        file => local_path(file),
    }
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

/// What `--events` writes: a line for each event, as it happens.
struct EventLog {
    out: Box<dyn Write + Send>,
    path: PathBuf,
    /// A line could not be written, so no more are.
    failed: bool,
}

/// Models that are built at the same time send their events from several threads.
type SharedLog = Option<Arc<Mutex<EventLog>>>;

impl EventLog {
    /// Replaces the file. `-` is standard output.
    fn open(path: Option<&Path>) -> Result<SharedLog> {
        let Some(path) = path else { return Ok(None) };
        let out: Box<dyn Write + Send> = match path == Path::new(STANDARD_OUTPUT) {
            true => Box::new(std::io::stdout()),
            false => {
                let file = File::create(path);
                Box::new(file.with_context(|| format!("creating {}", path.display()))?)
            }
        };
        let path = path.to_path_buf();
        let failed = false;
        Ok(Some(Arc::new(Mutex::new(Self { out, path, failed }))))
    }

    /// One write for the whole line, so that a reader sees no half of it.
    fn write(&mut self, line: String) {
        if self.failed {
            return;
        }
        let written = self.out.write_all((line + "\n").as_bytes());
        if let Err(e) = written.and_then(|()| self.out.flush()) {
            self.failed = true;
            let path = self.path.display();
            eprintln!("warning: no more events are written to {path}: {e}");
        }
    }
}

fn locked(log: &Mutex<EventLog>) -> MutexGuard<'_, EventLog> {
    log.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Write how the command ended as the last line of `--events`.
fn ended(log: &SharedLog, result: Result<()>) -> Result<()> {
    if let Some(log) = log {
        let error = result.as_ref().err();
        let error = error.map(|e| (format!("{e:#}"), pqflow::kind(e)));
        let error = error.as_ref().map(|(text, kind)| (text.as_str(), *kind));
        locked(log).write(event::finished(error, SystemTime::now()));
    }
    result
}

/// The project at `path`, whose events are printed as they come, and written to `log`.
fn printed(path: &Path, vars: Vec<String>, log: &SharedLog) -> Loader {
    let (lines, log) = (Lines::default(), log.clone());
    Project::loader(path).vars(vars).on_event(move |event| {
        let mut log = log.as_deref().map(locked);
        let is_out_taken = log
            .as_ref()
            .is_some_and(|log| log.path == Path::new(STANDARD_OUTPUT));
        match lines.line(&event) {
            Some(Line::Out(text)) if !is_out_taken => println!("{text}"),
            Some(Line::Out(text) | Line::Err(text)) => eprintln!("{text}"),
            None => {}
        }
        if let Some(log) = &mut log {
            log.write(event::to_json(&event, SystemTime::now()));
        }
    })
}

/// What a command reports whether or not it failed, and its error.
fn parts<R>(result: Result<R, Failed<R>>) -> (Result<()>, R) {
    match result {
        Ok(report) => (Ok(()), report),
        Err(failed) => (Err(failed.error), *failed.report),
    }
}

/// Another command has the output directory, so trying again helps: `EX_TEMPFAIL` of sysexits.h.
const TRY_AGAIN: u8 = 75;

#[tokio::main]
async fn main() -> ExitCode {
    let Err(error) = command(Cli::parse()).await else {
        return ExitCode::SUCCESS;
    };
    eprintln!("Error: {error:?}");
    match pqflow::kind(&error) {
        ErrorKind::LockHeld => TRY_AGAIN.into(),
        _ => ExitCode::FAILURE,
    }
}

async fn command(cli: Cli) -> Result<()> {
    let path = cli.project.as_path();
    let load = || printed(path, Vec::new(), &None).load();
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
            dry_run,
            explain,
            analyze,
            full,
            include_frozen,
            test,
            keep_going,
            defer,
            sample,
            no_publish,
            wait,
            jobs,
            watch,
            results,
            events,
            openlineage,
            vars,
        } => {
            let log = EventLog::open(events.as_deref())?;
            let result = async {
                let loader = printed(path, vars, &log);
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
                options.keep_going = keep_going;
                options.defer = defer;
                options.sample = sample.clone();
                options.no_publish = no_publish;
                options.wait = wait;
                options.jobs = jobs;
                options.explain = explain;
                options.analyze = analyze;
                options.openlineage = openlineage;
                if dry_run {
                    let plan = project.plan(&options).await?;
                    match events.as_deref() == Some(Path::new(STANDARD_OUTPUT)) {
                        true => eprintln!("{plan}"),
                        false => println!("{plan}"),
                    }
                    return Ok(());
                }
                let (result, report) = parts(project.run(&options).await);
                finish(results.as_deref(), result, |error| {
                    let elapsed = started.1.elapsed();
                    Results::run(started.0, elapsed, error, report.models, report.tests)
                        .with_sample(sample)
                })
            };
            ended(&log, result.await)
        }
        Cmd::Query { sql, as_of, vars } => {
            let project = printed(path, vars, &None).load()?;
            let rows = match as_of {
                Some(run_id) => project.query_as_of(&run_id, &sql).await?,
                None => project.query(&sql).await?,
            };
            println!("{}", rows.to_string().await?);
            Ok(())
        }
        Cmd::Diff {
            model,
            output_dir,
            exit_code,
        } => {
            let diff = load()?.diff(&model, &output_dir).await?;
            print!("{diff}");
            if exit_code && !diff.is_same() {
                bail!("'{model}' differs from {output_dir}");
            }
            Ok(())
        }
        Cmd::Rollback { model } => {
            load()?.rollback(&model).await?;
            Ok(())
        }
        Cmd::Rename { old, new, replace } => load()?.rename(&old, &new, replace).await,
        Cmd::Clean { yes, tables } => clean(&load()?, yes, tables).await,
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
            let project = printed(path, vars, &None).load()?;
            let report = project.compile(substrait).await?;
            print!("{}", report.text);
            if report.failed > 0 {
                bail!("{} of {} models failed", report.failed, report.total);
            }
            Ok(())
        }
        Cmd::Compact { model, events } => {
            let log = EventLog::open(events.as_deref())?;
            let result = async {
                let project = printed(path, Vec::new(), &log).load()?;
                project.compact(model.as_deref()).await?;
                Ok(())
            };
            ended(&log, result.await)
        }
        Cmd::Test {
            unit,
            select,
            vars,
            results,
            events,
        } => {
            let log = EventLog::open(events.as_deref())?;
            let result = async {
                let started = (SystemTime::now(), Instant::now());
                let project = printed(path, vars, &log).load()?;
                let mut options = TestOptions::default();
                options.select = select;
                options.unit = unit;
                let (result, report) = parts(project.test(&options).await);
                finish(results.as_deref(), result, |error| {
                    Results::test(started.0, started.1.elapsed(), error, report.tests)
                })
            };
            ended(&log, result.await)
        }
    }
}

async fn clean(project: &Project, yes: bool, tables: bool) -> Result<()> {
    let left = match yes {
        true => project.clean(tables).await?,
        false => project.leftovers().await?,
    };
    print!("{left}");
    match (yes, left.any_removable()) {
        (false, true) => println!(
            "nothing was removed; `pqflow clean --yes` deletes the files, and with --tables also \
             drops the tables"
        ),
        (true, true) => println!("`pqflow clean --yes --tables` also drops the tables"),
        (_, false) if left.found.is_empty() => println!("nothing is left of models that are gone"),
        (_, false) => {}
    }
    Ok(())
}
