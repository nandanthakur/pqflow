//! A project as one load found it: its folder, its config, its models and the values of its
//! variables. Nothing changes it, so what a function gets of it belongs together.

use crate::project::config::Config;
use crate::project::dag::Dag;
use crate::project::vars;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub struct Loaded {
    root: PathBuf,
    config: Config,
    dag: Dag,
    vars: vars::Values,
}

impl Loaded {
    pub fn new(root: impl Into<PathBuf>, config: Config, dag: Dag, vars: vars::Values) -> Self {
        Self {
            root: root.into(),
            config,
            dag,
            vars,
        }
    }

    /// The same project with another config, such as one with fewer tests.
    pub(crate) fn with_config(&self, config: Config) -> Self {
        Self::new(&self.root, config, self.dag.clone(), self.vars.clone())
    }

    /// The folder of `pqflow.toml`, which relative paths start from.
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn dag(&self) -> &Dag {
        &self.dag
    }

    /// The defaults of `[vars]` with `--vars` on top.
    pub fn vars(&self) -> &vars::Values {
        &self.vars
    }
}
