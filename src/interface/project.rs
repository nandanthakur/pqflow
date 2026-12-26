//! `Project`: a project that was loaded and checked, with a method per command, and `Loader`,
//! which loads one with variables and an event handler.

use crate::describe::catalog::{self, Catalog};
use crate::describe::inspect;
use crate::engine::compile;
use crate::engine::data_tests::{self, SqlTest};
use crate::engine::load::Loading;
use crate::engine::runner;
use crate::engine::{as_of, metrics, query, test_run, watch};
use crate::events::event::{Event, Events};
use crate::events::outcomes::{Compaction, ModelResult, TestResult};
use crate::interface::options::{RunOptions, TestOptions, WatchOptions};
use crate::interface::report::{reported, Failed, RunReport, TestReport};
use crate::outputs::{compact, snapshot};
use crate::project::config::Config;
use crate::project::connector::{DestinationType, SourceType};
use crate::project::dag::{render_dag, Dag};
use crate::project::vars;
use anyhow::Result;
use datafusion::prelude::DataFrame;
use std::convert::Infallible;
use std::fmt;
use std::path::{Path, PathBuf};

/// How a project is loaded: `Project::loader(path).vars(["country=DE"]).load()?`.
#[derive(Clone)]
pub struct Loader(Loading);

impl Loader {
    /// Set model variables, each as `key=value`, over the defaults in `[vars]`.
    pub fn vars<V: Into<String>>(self, vars: impl IntoIterator<Item = V>) -> Self {
        Self(self.0.with_vars(vars))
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

    /// Read `pqflow.toml` and the models, and check all that can be checked without data.
    pub fn load(self) -> Result<Project> {
        let (cfg, dag) = self.0.load()?;
        Ok(Project {
            loader: self,
            cfg,
            dag,
        })
    }

    /// Run every model, then rerun what changes, loading the project again each time. It
    /// ends only with a variable that can't be set, or when the caller drops the future: a
    /// failed run is an event (`Event::RunFailed`).
    pub async fn watch(&self, options: &WatchOptions) -> Result<Infallible> {
        let quiet = Loading {
            events: Events::default(),
            ..self.0.clone()
        };
        // A pqflow.toml that doesn't load may be repaired while this watches; variables can't.
        if let Ok(cfg) = quiet.config() {
            vars::resolve(&vars::from_config(&cfg.vars)?, &quiet.vars)?;
        }
        if let Ok((_, dag)) = quiet.load() {
            let sql_tests = tests_of_run(&quiet.project, options.test)?;
            self.warn_unused_vars(&dag, &sql_tests, None);
        }
        watch::watch(&self.0, options.jobs, options.test).await
    }

    /// Warn about each variable that was set and that no model, none of `sql_tests` and not
    /// `query` uses.
    fn warn_unused_vars(&self, dag: &Dag, sql_tests: &[SqlTest], query: Option<&str>) {
        for key in vars::unused_keys(&self.0.vars, dag, query) {
            if !sql_tests.iter().any(|t| t.variables.contains(&key)) {
                let warning = format!("--vars key '{key}' is not used by any model");
                self.0.events.warn(warning);
            }
        }
    }
}

/// The SQL tests a run needs: none unless it tests.
fn tests_of_run(path: &Path, test: bool) -> Result<Vec<SqlTest>> {
    match test {
        true => data_tests::load(path),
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
    cfg: Config,
    dag: Dag,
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
        let result = self.run_models(options, &mut models, &mut tests).await;
        let tests = options.test.then_some(tests);
        reported(result, RunReport { models, tests })
    }

    async fn run_models(
        &self,
        options: &RunOptions,
        models: &mut Vec<ModelResult>,
        tests: &mut Vec<TestResult>,
    ) -> Result<()> {
        let sql_tests = tests_of_run(self.path(), options.test)?;
        self.loader.warn_unused_vars(&self.dag, &sql_tests, None);
        let selected = options.select.as_ref();
        let selected = selected.map(|s| self.dag.select(s)).transpose()?;
        let options = runner::RunOptions {
            selected: selected.as_ref(),
            full_refresh: options.full_refresh,
            explain: options.explain,
            jobs: options.jobs,
            skip_up_to_date: !options.full,
            reset_state: options.full,
            include_frozen: options.include_frozen,
            now: None,
            analyze: options.analyze,
            test: options.test,
            events: self.events().clone(),
            stop: None,
        };
        let (path, cfg) = (self.path(), self.config());
        runner::run_recorded(path, &cfg, &self.dag, &options, models, tests).await?;
        Ok(())
    }

    /// Run the unit tests, the freshness and column checks and the SQL tests. The last
    /// three read the outputs of an earlier run.
    pub async fn test(&self, options: &TestOptions) -> Result<TestReport, Failed<TestReport>> {
        let mut tests = Vec::new();
        let result = self.run_tests(options, &mut tests).await;
        reported(result, TestReport { tests })
    }

    async fn run_tests(&self, options: &TestOptions, tests: &mut Vec<TestResult>) -> Result<()> {
        let sql_tests = tests_of_run(self.path(), !options.unit)?;
        self.loader.warn_unused_vars(&self.dag, &sql_tests, None);
        let selected = options.select.as_ref();
        let selected = selected.map(|s| self.dag.select(s)).transpose()?;
        let which = (options.unit, selected.as_ref());
        let (path, cfg, events) = (self.path(), self.config(), self.events());
        test_run::run(path, &cfg, &self.dag, which, sql_tests, tests, events).await
    }

    /// The rows of `sql` over the sources and the built outputs. They are read when the
    /// `DataFrame` is collected or streamed.
    pub async fn query(&self, sql: &str) -> Result<DataFrame> {
        self.loader.warn_unused_vars(&self.dag, &[], Some(sql));
        query::query(self.path(), &self.config(), &self.dag, sql).await
    }

    /// `query`, reading each model from its snapshot of the run `run_id` where it has one.
    pub async fn query_as_of(&self, run_id: &str, sql: &str) -> Result<DataFrame> {
        self.loader.warn_unused_vars(&self.dag, &[], Some(sql));
        as_of::query_as_of(self.path(), &self.config(), &self.dag, run_id, sql).await
    }

    /// The rows of the metric `name`, grouped by the dimensions `by`.
    pub async fn metric(&self, name: &str, by: &[String]) -> Result<DataFrame> {
        metrics::run(self.path(), &self.config(), &self.dag, name, by).await
    }

    /// Rewrite directory outputs into fewer files: that of `model`, or all of them.
    pub async fn compact(&self, model: Option<&str>) -> Result<Vec<Compaction>> {
        let (path, cfg, events) = (self.path(), self.config(), self.events());
        compact::compact(path, &cfg, &self.dag, model, events).await
    }

    /// Restore the newest snapshot of `model` as its output, and return that snapshot's run id.
    pub async fn rollback(&self, model: &str) -> Result<String> {
        let (path, cfg, events) = (self.path(), self.config(), self.events());
        snapshot::rollback(path, &cfg, &self.dag, model, events).await
    }

    /// Plan every model without reading outputs; `substrait` also writes Substrait plans.
    pub async fn compile(&self, substrait: bool) -> Result<compile::Report> {
        self.loader.warn_unused_vars(&self.dag, &[], None);
        compile::compile(self.path(), &self.config(), &self.dag, substrait).await
    }

    /// Every source and model with its columns, settings and lineage.
    pub async fn catalog(&self) -> Result<Catalog> {
        catalog::catalog(self.path(), &self.config(), &self.dag).await
    }

    /// The Parquet layout of a built output and the settings it points to.
    pub async fn inspect(&self, model: &str) -> Result<inspect::Report> {
        inspect::inspect(self.path(), &self.config(), &self.dag, model).await
    }

    /// The names of the models, in run order.
    pub fn models(&self) -> impl Iterator<Item = &str> {
        self.dag.models().iter().map(|m| m.name.as_str())
    }

    /// A line for each model, in run order, with the tables it reads.
    pub fn render_dag(&self) -> String {
        render_dag(&self.dag)
    }

    pub fn path(&self) -> &Path {
        &self.loader.0.project
    }

    fn events(&self) -> &Events {
        &self.loader.0.events
    }

    /// The config for one command: the copy has fetched no sheets yet.
    fn config(&self) -> Config {
        self.cfg.clone()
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
            .field("path", &self.0.project)
            .finish_non_exhaustive()
    }
}
