//! Loading a project: its config, the DAG with its settings, and every check that
//! needs no data.

use crate::engine::checks;
use crate::engine::cluster;
use crate::engine::metrics;
use crate::engine::publish;
use crate::engine::unit_tests;
use crate::events::event::Events;
use crate::project::config::Config;
use crate::project::dag::Dag;
use crate::project::settings;
use crate::project::vars;
use anyhow::Result;
use std::path::Path;

/// Load pqflow.toml and build the model DAG with its settings applied. Warnings are dropped.
pub fn load_project(project: &Path) -> Result<(Config, Dag)> {
    load_project_with(project, &[], &Events::default())
}

/// `load_project` with `--vars key=value` arguments on top of the `[vars]` defaults.
pub fn load_project_with(
    project: &Path,
    cli_vars: &[String],
    events: &Events,
) -> Result<(Config, Dag)> {
    let mut cfg = Config::load(project, events)?;
    cfg.resolved_vars = vars::resolve(&vars::from_config(&cfg.vars)?, cli_vars)?;
    let defaults = settings::ParquetWrite::of_config(&cfg)?;
    let dag = Dag::load(project, &cfg.source_names())?
        .with_settings(&cfg.models.settings)?
        .with_parquet_defaults(&defaults)
        .with_vars(&cfg.resolved_vars);
    metrics::validate(&cfg, &dag)?;
    unit_tests::validate(&cfg, &dag)?;
    publish::validate(&cfg, &dag)?;
    cluster::validate(&cfg, &dag)?;
    checks::validate(&cfg, &dag)?;
    Ok((cfg, dag))
}
