//! A project as one load found it: its folder, its config, its models and the values of its
//! variables. Nothing changes it, so what a function gets of it belongs together.

use crate::project::config::Config;
use crate::project::dag::{names_read, Dag};
use crate::project::files::ProjectFiles;
use crate::project::vars;
use anyhow::Result;
use std::collections::BTreeSet;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct Loaded {
    files: ProjectFiles,
    config: Config,
    dag: Dag,
    vars: vars::Values,
}

impl Loaded {
    pub fn new(files: ProjectFiles, config: Config, dag: Dag, vars: vars::Values) -> Self {
        Self {
            files,
            config,
            dag,
            vars,
        }
    }

    /// The same project with another config, such as one with fewer tests.
    pub(crate) fn with_config(&self, config: Config) -> Self {
        Self {
            files: self.files.clone(),
            config,
            dag: self.dag.clone(),
            vars: self.vars.clone(),
        }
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
