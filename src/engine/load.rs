//! Loading a project: its config, the DAG with its settings, and every check that
//! needs no data.

use crate::connectors::built_in::built_in;
use crate::engine::checks;
use crate::engine::cluster;
use crate::engine::metrics;
use crate::engine::publish;
use crate::engine::unit_tests;
use crate::events::event::Events;
use crate::project::column_notes;
use crate::project::config::Config;
use crate::project::connector::Connectors;
use crate::project::dag::Dag;
use crate::project::files::ProjectFiles;
use crate::project::functions;
use crate::project::loaded::Loaded;
use crate::project::settings;
use crate::project::vars;
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::mistakes;
use anyhow::Result;
use std::path::{Path, PathBuf};

/// What a project is loaded from, each time it is.
#[derive(Clone)]
pub struct Loading {
    pub files: ProjectFiles,
    /// `--vars key=value` arguments, on top of the `[vars]` defaults.
    pub vars: Vec<String>,
    /// The types of source and destination the project can name.
    pub connectors: Connectors,
    /// Where the warnings go.
    pub events: Events,
}

impl Loading {
    /// The project in the directory `project`, with pqflow's own connectors and no variables;
    /// its events are dropped.
    pub fn of(project: impl Into<PathBuf>) -> Self {
        Self {
            files: ProjectFiles::of(project),
            vars: Vec::new(),
            connectors: built_in(),
            events: Events::default(),
        }
    }

    pub fn with_vars<V: Into<String>>(mut self, vars: impl IntoIterator<Item = V>) -> Self {
        self.vars.extend(vars.into_iter().map(Into::into));
        self
    }

    pub fn config(&self) -> Result<Config> {
        Config::load(&self.files, &self.connectors, &self.events)
    }

    /// Load the config and build the model DAG with its settings applied.
    pub fn load(&self) -> Result<Loaded> {
        self.checked().of_kind(ErrorKind::InvalidProject)
    }

    fn checked(&self) -> Result<Loaded> {
        let cfg = self.config()?;
        for link in self.files.unread_links() {
            self.events.warn(format!(
                "{link} is a link to a folder, so the .sql files in it are not read"
            ));
        }
        let vars = vars::resolve(&vars::from_config(&cfg.vars)?, &self.vars)?;
        let defaults = settings::ParquetWrite::of_config(&cfg)?;
        functions::refuse_known(&cfg.functions)?;
        let dag = Dag::load_with(&self.files, &cfg, &self.connectors)?
            .with_parquet_defaults(&defaults)
            .with_exact_decimals(cfg.exact_decimals)
            .with_quarantine(&cfg)?
            .with_kept_values(&cfg.sources)?
            .with_keys(&cfg.keys)?
            .with_vars(&vars);
        let loaded = Loaded::new(self.files.clone(), cfg, dag, vars);
        let (cfg, dag) = (loaded.config(), loaded.dag());
        mistakes::all([
            column_notes::validate(cfg, dag),
            metrics::validate(cfg, dag),
            unit_tests::validate(cfg, dag),
            cluster::validate(cfg, dag),
            checks::validate(cfg, dag),
            publish::validate(&loaded),
        ])?;
        Ok(loaded)
    }
}

/// `Loading::load` with nothing but the directory.
pub fn load_project(project: &Path) -> Result<Loaded> {
    Loading::of(project).load()
}
