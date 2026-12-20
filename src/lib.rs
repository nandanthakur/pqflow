//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.

pub mod catalog;
pub mod checks;
pub mod compact;
pub mod compile;
pub mod config;
pub mod dag;
pub mod gen;
pub mod location;
pub mod metrics;
pub mod report;
pub mod runner;
pub mod settings;
pub mod snapshot;
pub mod state;
pub mod watch;

use anyhow::Result;
use std::path::Path;

/// Load pqflow.toml and build the model DAG with its settings applied.
pub fn load_project(project: &Path) -> Result<(config::Config, dag::Dag)> {
    let cfg = config::Config::load(project)?;
    let defaults = settings::ParquetWrite::of_config(&cfg)?;
    let dag = dag::Dag::load(project, &cfg.source_names())?
        .with_settings(&cfg.models.settings)?
        .with_parquet_defaults(&defaults);
    metrics::validate(&cfg, &dag)?;
    Ok((cfg, dag))
}
