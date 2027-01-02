//! A project as one load found it: its folder, its config, its models and the values of its
//! variables. Nothing changes it, so what a function gets of it belongs together.

use crate::project::config::{Config, Freshness};
use crate::project::dag::{names_read, Dag, Model};
use crate::project::files::ProjectFiles;
use crate::project::vars;
use crate::storage::location::Location;
use anyhow::{bail, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Debug, Clone)]
pub struct Loaded {
    files: ProjectFiles,
    config: Config,
    dag: Dag,
    vars: vars::Values,
    elsewhere: BTreeMap<String, Elsewhere>,
    sample: Option<Freshness>,
}

/// An output that is read from another `output_dir` than the project's (`run --defer`).
#[derive(Debug, Clone)]
pub(crate) struct Elsewhere {
    pub(crate) location: Location,
    /// The objects of a folder in remote storage, as the run state over there has them.
    pub(crate) listed: Option<Vec<String>>,
}

impl Loaded {
    pub fn new(files: ProjectFiles, config: Config, dag: Dag, vars: vars::Values) -> Self {
        Self {
            files,
            config,
            dag,
            vars,
            elsewhere: BTreeMap::new(),
            sample: None,
        }
    }

    /// The same project with another config, such as one with fewer tests.
    pub(crate) fn with_config(&self, config: Config) -> Self {
        Self {
            config,
            ..self.clone()
        }
    }

    /// The same project, whose models `elsewhere` are only read, from there.
    pub(crate) fn with_outputs_of(&self, elsewhere: BTreeMap<String, Elsewhere>) -> Self {
        Self {
            elsewhere,
            ..self.clone()
        }
    }

    /// The same project on a sample of its data: of each source the rows in the last `length`
    /// before its newest one, such as `3 days`. None of it is published or kept as a snapshot, and
    /// it runs here, as a cluster reads the files of a source itself.
    pub fn sampled(&self, length: &str) -> Result<Self> {
        let Some(sample) = Freshness::parse(length) else {
            bail!(
                "--sample must be a length of time such as \"24h\" or \"3 days\", got \"{length}\""
            );
        };
        let config = Config {
            cluster: None,
            ..self.config.clone()
        };
        let dag = self.dag.clone().map_models(|model| {
            Ok(Model {
                publish: Vec::new(),
                keep_snapshots: Some(0),
                full_refresh: true,
                cluster: None,
                ..model
            })
        })?;
        Ok(Self {
            config,
            dag,
            sample: Some(sample),
            ..self.clone()
        })
    }

    /// How much of its sources it reads; all when `None`.
    pub(crate) fn sample(&self) -> Option<&Freshness> {
        self.sample.as_ref()
    }

    pub(crate) fn elsewhere(&self) -> &BTreeMap<String, Elsewhere> {
        &self.elsewhere
    }

    /// The folder of the project, which relative paths start from.
    pub fn root(&self) -> &Path {
        self.files.root()
    }

    /// Where its text comes from. The SQL tests are read by the commands that need them.
    pub fn files(&self) -> &ProjectFiles {
        &self.files
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn dag(&self) -> &Dag {
        &self.dag
    }

    /// `refs`, the names in a SQL text, as the project writes its models and sources.
    pub(crate) fn names_read(&self, refs: &BTreeSet<String>) -> Result<BTreeSet<String>> {
        let models = self.dag.models().iter().map(|m| m.name.as_str());
        let sources = self.config.sources.keys().map(String::as_str);
        names_read(refs, &models.chain(sources).collect())
    }

    /// The defaults of `[vars]` with `--vars` on top.
    pub fn vars(&self) -> &vars::Values {
        &self.vars
    }
}
