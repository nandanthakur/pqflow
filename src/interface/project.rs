//! `Project`: a project that was loaded and checked, with a method per command, and `Loader`,
//! which loads one with variables and an event handler.

use crate::describe::catalog::{self, Catalog};
use crate::describe::inspect;
use crate::engine::compile;
use crate::engine::data_tests::{self, SqlTest};
use crate::engine::diff::{self, Diff};
use crate::engine::load::Loading;
use crate::engine::runner;
use crate::engine::{as_of, clean, defer, metrics, query, test_run, watch};
use crate::events::event::{Event, Events};
use crate::events::outcomes::{Compaction, ModelResult, TestResult};
use crate::inputs::work::Work;
use crate::interface::lineage_log::LineageLog;
use crate::interface::options::{RunOptions, TestOptions, WatchOptions};
use crate::interface::report::{kind, reported, Failed, Leftovers, RunPlan, RunReport, TestReport};
use crate::outputs::run_history::{self, Ended};
use crate::outputs::{compact, rename, snapshot};
use crate::project::connector::{DestinationType, SourceType};
use crate::project::dag::render_dag;
use crate::project::loaded::Loaded;
use crate::project::vars;
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::units::parse_duration;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::prelude::DataFrame;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

/// How a project is loaded: `Project::loader(path).vars(["country=DE"]).load()?`.
///
/// A program that makes its models needs no files for them. As soon as one of `config`, `model`
/// and `data_test` is called, nothing is read from the folder but the sources; relative paths
/// still start there, and the outputs go there.
///
/// ```no_run
/// # fn example() -> anyhow::Result<()> {
/// let project = pqflow::Project::loader("/data/warehouse")
///     .config("[sources]\norders = \"orders.parquet\"")
///     .model("daily", "SELECT day, count(*) AS orders FROM orders GROUP BY day")
///     .data_test("no_empty_day", "SELECT * FROM daily WHERE orders = 0")
///     .load()?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Loader(Loading);

impl Loader {
    /// Set model variables, each as `key=value`, over the defaults in `[vars]`.
    pub fn vars<V: Into<String>>(self, vars: impl IntoIterator<Item = V>) -> Self {
        Self(self.0.with_vars(vars))
    }

    /// Take `toml` as the text of `pqflow.toml`.
    pub fn config(mut self, toml: impl Into<String>) -> Self {
        self.0.files = self.0.files.with_config(toml.into());
        self
    }

    /// Add a model, with the text that its file in `models/` would have, `-- pqflow:` lines too.
    pub fn model(mut self, name: impl Into<String>, sql: impl Into<String>) -> Self {
        self.0.files = self.0.files.with_model(name.into(), sql.into());
        self
    }

    /// Add a SQL test, with the text that its file in `data_tests/` would have.
    pub fn data_test(mut self, name: impl Into<String>, sql: impl Into<String>) -> Self {
        self.0.files = self.0.files.with_data_test(name.into(), sql.into());
        self
    }

    /// Call `handler` with every event of the loading and of what the project then does. The
    /// command waits for it, so a slow one should pass the event on; models that are built at
    /// the same time can call it from several threads. Without a handler, events are dropped,
    /// warnings too.
    pub fn on_event(mut self, handler: impl Fn(Event) + Send + Sync + 'static) -> Self {
        self.0.events = Events::to(handler);
        self
    }

    /// Let `[sources]` name a type of source of your own, next to those of pqflow. `load` fails
    /// when another one has its name.
    pub fn source_type(mut self, kind: impl SourceType + 'static) -> Self {
        self.0.connectors = self.0.connectors.with_source(kind);
        self
    }

    /// Let the `publish` of a model name a type of destination of your own.
    pub fn destination_type(mut self, kind: impl DestinationType + 'static) -> Self {
        self.0.connectors = self.0.connectors.with_destination(kind);
        self
    }

    /// Read the config and the models, and check all that can be checked without data.
    pub fn load(self) -> Result<Project> {
        let loaded = self.0.load()?;
        Ok(Project {
            loader: self,
            loaded,
        })
    }

    /// Run every model, then rerun what changes, loading the project again each time. It
    /// ends only with a variable that can't be set, or when the caller drops the future: a
    /// failed run is an event (`Event::RunFailed`). A project given as text has no files to watch.
    pub async fn watch(&self, options: &WatchOptions) -> Result<Infallible> {
        if self.0.files.is_given() {
            let why = "only a project in files can be watched, and this one was given as text";
            return Err(ErrorKind::InvalidProject.error(anyhow!(why)));
        }
        let quiet = Loading {
            events: Events::default(),
            ..self.0.clone()
        };
        // A pqflow.toml that doesn't load may be repaired while this watches; variables can't.
        if let Ok(cfg) = quiet.config() {
            let set = vars::from_config(&cfg.vars).and_then(|v| vars::resolve(&v, &quiet.vars));
            set.of_kind(ErrorKind::InvalidProject)?;
        }
        if let Ok(loaded) = quiet.load() {
            let sql_tests = tests_of_run(&loaded, options.test)?;
            self.warn_unused_vars(&loaded, &sql_tests, None);
        }
        watch::watch(&self.0, options.jobs, options.test).await
    }

    /// Warn about each variable that was set and that no model, none of `sql_tests` and not
    /// `query` uses.
    fn warn_unused_vars(&self, loaded: &Loaded, sql_tests: &[SqlTest], query: Option<&str>) {
        // One that can't be expanded fails when it runs.
        let query = query.map(|sql| (loaded.config().functions.expanded(sql)).unwrap_or_default());
        for key in vars::unused_keys(&self.0.vars, loaded.dag(), query.as_deref()) {
            if !sql_tests.iter().any(|t| t.variables.contains(&key)) {
                let warning = format!("--vars key '{key}' is not used by any model");
                self.0.events.warn(warning);
            }
        }
    }
}

fn wait(text: &str) -> Result<Duration> {
    parse_duration(text).with_context(|| {
        format!("--wait must be a length of time such as \"90 seconds\" or \"10 minutes\", got \"{text}\"")
    })
}

/// `events`, and the id of the run that they tell of.
fn with_run_id(events: &Events) -> (Events, Arc<OnceLock<String>>) {
    let (found, inner) = (Arc::new(OnceLock::new()), events.clone());
    let id = Arc::clone(&found);
    let events = Events::to(move |event| {
        if let Event::RunStarted { run_id, .. } = &event {
            id.get_or_init(|| run_id.clone());
        }
        inner.send(event);
    });
    (events, found)
}

/// The SQL tests a run needs: none unless it tests.
fn tests_of_run(loaded: &Loaded, test: bool) -> Result<Vec<SqlTest>> {
    match test {
        true => data_tests::load(loaded).of_kind(ErrorKind::InvalidProject),
        false => Ok(Vec::new()),
    }
}

/// A project as its files were when it was loaded: to see changes in `pqflow.toml` or
/// `models/`, load it again. Data is read by each command.
///
/// Commands that write take a lock on the output directory, so two at the same time on one
/// project don't mix: the second fails with `LockHeld`. The others can run at any time.
pub struct Project {
    loader: Loader,
    loaded: Loaded,
}

impl Project {
    /// Load the project in the directory `path`, dropping its events.
    pub fn load(path: impl Into<PathBuf>) -> Result<Self> {
        Self::loader(path).load()
    }

    pub fn loader(path: impl Into<PathBuf>) -> Loader {
        Loader(Loading::of(path))
    }

    /// Build the models and write each to Parquet.
    pub async fn run(&self, options: &RunOptions) -> Result<RunReport, Failed<RunReport>> {
        let (mut models, mut tests) = (Vec::new(), Vec::new());
        let started = (SystemTime::now(), Instant::now());
        let (events, run_id) = with_run_id(self.events());
        let result = self
            .run_models(options, &events, &mut models, &mut tests)
            .await;
        let ended = Ended {
            command: "run",
            run_id: run_id.get().cloned(),
            started_at: started.0,
            elapsed: started.1.elapsed(),
            error_kind: result.as_ref().err().map(kind),
            sample: options.sample.as_deref(),
            models: &models,
            tests: &tests,
        };
        run_history::keep(&self.loaded, ended, self.events()).await;
        let tests = options.test.then_some(tests);
        reported(result, RunReport { models, tests })
    }

    /// What `run` would do with each model, and why, without writing anything. It opens no
    /// source, so one that is broken is only found by the run.
    pub async fn plan(&self, options: &RunOptions) -> Result<RunPlan> {
        let sql_tests = tests_of_run(&self.loaded, options.test)?;
        self.loader.warn_unused_vars(&self.loaded, &sql_tests, None);
        let (loaded, selected) = self.to_run(options).await?;
        let options = self.runner_options(options, selected.as_ref());
        let models = runner::plan(&Work::on(&loaded), &options).await?;
        Ok(RunPlan { models })
    }

    async fn run_models(
        &self,
        options: &RunOptions,
        events: &Events,
        models: &mut Vec<ModelResult>,
        tests: &mut Vec<TestResult>,
    ) -> Result<()> {
        let wait = options.wait.as_deref().map(wait).transpose()?;
        let sql_tests = tests_of_run(&self.loaded, options.test)?;
        self.loader.warn_unused_vars(&self.loaded, &sql_tests, None);
        let (loaded, selected) = self.to_run(options).await?;
        let lineage = options.openlineage.as_deref();
        let lineage = lineage.map(|to| LineageLog::open(to, &loaded, events));
        let lineage = lineage.transpose()?;
        let mut options = self.runner_options(options, selected.as_ref());
        options.wait = wait;
        options.events = match &lineage {
            Some(lineage) => lineage.events(),
            None => events.clone(),
        };
        let result = runner::run_recorded(&Work::on(&loaded), &options, models, tests).await;
        if let Some(lineage) = lineage {
            lineage.finish().await;
        }
        result?;
        Ok(())
    }

    fn selected(&self, options: &RunOptions) -> Result<Option<BTreeSet<String>>> {
        let selector = options.select.as_ref();
        selector.map(|s| self.loaded.dag().select(s)).transpose()
    }

    /// The project as `options` has it read its outputs (`defer`) or its sources (`sample`), and
    /// the models that are left to run.
    async fn to_run(
        &self,
        options: &RunOptions,
    ) -> Result<(Cow<'_, Loaded>, Option<BTreeSet<String>>)> {
        let selected = self.selected(options)?;
        let from = match (&options.defer, &options.sample) {
            (None, None) => return Ok((Cow::Borrowed(&self.loaded), selected)),
            (None, Some(length)) => {
                return Ok((Cow::Owned(self.loaded.sampled(length)?), selected));
            }
            (Some(_), Some(_)) => bail!("defer and sample don't go together"),
            (Some(from), None) => from,
        };
        let asked = defer::Asked {
            selected: selected.as_ref(),
            full: options.full,
            full_refresh: options.full_refresh,
        };
        let (loaded, to_run) = defer::defer(&self.loaded, from, &asked, self.events()).await?;
        Ok((Cow::Owned(loaded), Some(to_run)))
    }

    fn runner_options<'a>(
        &self,
        options: &'a RunOptions,
        selected: Option<&'a BTreeSet<String>>,
    ) -> runner::RunOptions<'a> {
        // What an earlier sample has left says nothing about this one.
        let is_sample = options.sample.is_some();
        runner::RunOptions {
            selected,
            selector: options.select.as_ref(),
            full_refresh: options.full_refresh || is_sample,
            explain: options.explain,
            trace: options.openlineage.is_some(),
            jobs: options.jobs,
            skip_up_to_date: !(options.full || is_sample),
            reset_state: options.full || is_sample,
            include_frozen: options.include_frozen || is_sample,
            now: None,
            analyze: options.analyze,
            test: options.test,
            keep_going: options.keep_going,
            no_publish: options.no_publish,
            wait: None,
            events: self.events().clone(),
            stop: None,
        }
    }

    /// Run the unit tests, the freshness and column checks and the SQL tests. The last
    /// three read the outputs of an earlier run.
    pub async fn test(&self, options: &TestOptions) -> Result<TestReport, Failed<TestReport>> {
        let mut tests = Vec::new();
        let started = (SystemTime::now(), Instant::now());
        let result = self.run_tests(options, &mut tests).await;
        let ended = Ended {
            command: "test",
            run_id: None,
            started_at: started.0,
            elapsed: started.1.elapsed(),
            error_kind: result.as_ref().err().map(kind),
            sample: None,
            models: &[],
            tests: &tests,
        };
        run_history::keep(&self.loaded, ended, self.events()).await;
        reported(result, TestReport { tests })
    }

    async fn run_tests(&self, options: &TestOptions, tests: &mut Vec<TestResult>) -> Result<()> {
        let sql_tests = tests_of_run(&self.loaded, !options.unit)?;
        self.loader.warn_unused_vars(&self.loaded, &sql_tests, None);
        let selected = options.select.as_ref();
        let selected = selected.map(|s| self.loaded.dag().select(s)).transpose()?;
        let which = (options.unit, selected.as_ref());
        test_run::run(&self.loaded, which, sql_tests, tests, self.events()).await
    }

    /// The rows of `sql` over the sources and the built outputs. They are read when the
    /// `DataFrame` is collected or streamed.
    pub async fn query(&self, sql: &str) -> Result<DataFrame> {
        self.loader.warn_unused_vars(&self.loaded, &[], Some(sql));
        query::query(&self.work(), sql).await
    }

    /// `query`, reading each model from its snapshot of the run `run_id` where it has one.
    pub async fn query_as_of(&self, run_id: &str, sql: &str) -> Result<DataFrame> {
        self.loader.warn_unused_vars(&self.loaded, &[], Some(sql));
        as_of::query_as_of(&self.work(), run_id, sql).await
    }

    /// The rows of the metric `name`, grouped by the dimensions `by`.
    pub async fn metric(&self, name: &str, by: &[String]) -> Result<DataFrame> {
        metrics::run(&self.work(), name, by).await
    }

    /// Rewrite directory outputs into fewer files: that of `model`, or all of them.
    pub async fn compact(&self, model: Option<&str>) -> Result<Vec<Compaction>> {
        compact::compact(&self.loaded, model, self.events()).await
    }

    /// Restore the newest snapshot of `model` as its output, and return that snapshot's run id.
    pub async fn rollback(&self, model: &str) -> Result<String> {
        snapshot::rollback(&self.loaded, model, self.events()).await
    }

    /// Give the output of `from`, a model that isn't in the project any more, to the model `to`,
    /// with its snapshots and its rows in quarantine. With `replace` the output that `to` has
    /// is deleted; without, having one is an error.
    pub async fn rename(&self, from: &str, to: &str, replace: bool) -> Result<()> {
        rename::rename(&self.loaded, (from, to), replace, self.events()).await
    }

    /// What models that are gone from the project have left: their files in `output_dir`, and the
    /// tables they were published to. Also the tables that the other models aren't published to any
    /// more. Changes nothing.
    pub async fn leftovers(&self) -> Result<Leftovers> {
        let found = clean::leftovers(&self.loaded, self.events()).await?;
        Ok(Leftovers { found })
    }

    /// Delete the files that models which are gone have left, and with `tables` also drop their
    /// tables. Returns what is left then.
    pub async fn clean(&self, tables: bool) -> Result<Leftovers> {
        let found = clean::clean(&self.loaded, tables, self.events()).await?;
        Ok(Leftovers { found })
    }

    /// Plan every model without reading outputs; `substrait` also writes Substrait plans.
    pub async fn compile(&self, substrait: bool) -> Result<compile::Report> {
        self.loader.warn_unused_vars(&self.loaded, &[], None);
        compile::compile(&self.work(), substrait).await
    }

    /// Every source and model with its columns, settings and lineage.
    pub async fn catalog(&self) -> Result<Catalog> {
        catalog::catalog(&self.work()).await
    }

    /// The Parquet layout of a built output and the settings it points to.
    pub async fn inspect(&self, model: &str) -> Result<inspect::Report> {
        inspect::inspect(&self.loaded, model).await
    }

    /// How the built output of `model` differs from the one in `output_dir`, that of another run
    /// of the project.
    pub async fn diff(&self, model: &str, output_dir: &str) -> Result<Diff> {
        diff::diff(&self.loaded, model, output_dir).await
    }

    /// The names of the models, in run order.
    pub fn models(&self) -> impl Iterator<Item = &str> {
        self.loaded.dag().models().iter().map(|m| m.name.as_str())
    }

    /// A line for each model, in run order, with the tables it reads.
    pub fn render_dag(&self) -> String {
        render_dag(self.loaded.dag())
    }

    pub fn path(&self) -> &Path {
        self.loaded.root()
    }

    fn events(&self) -> &Events {
        &self.loader.0.events
    }

    /// For one command, which opens the sources again.
    fn work(&self) -> Work<'_> {
        Work::on(&self.loaded)
    }
}

// The config can hold passwords, and so can variables: neither is shown.
impl fmt::Debug for Project {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut project = f.debug_struct("Project");
        project.field("path", &self.path()).finish_non_exhaustive()
    }
}

impl fmt::Debug for Loader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut loader = f.debug_struct("Loader");
        loader
            .field("path", &self.0.files.root())
            .finish_non_exhaustive()
    }
}
