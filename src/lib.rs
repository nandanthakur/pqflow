//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.
//!
//! The modules are public for the command line in `main.rs` and for `tests/`.

mod arrow_source;
pub mod as_of;
mod azure_copy;
pub mod catalog;
pub mod checks;
pub mod cluster;
mod column_types;
pub mod compact;
pub mod compile;
pub mod config;
pub mod dag;
pub mod data_tests;
pub mod database;
mod excel;
mod executed_plans;
pub mod expand;
mod files;
pub mod gen;
#[cfg(feature = "google-sheets")]
pub mod google_sheets;
pub mod inspect;
pub mod lineage;
mod local_output;
pub mod location;
pub mod lock;
pub mod metrics;
mod object_copy;
mod output_paths;
mod output_types;
mod output_write;
mod outputs;
mod parquet_footer;
mod parquet_write;
mod partition_case;
mod partition_types;
pub mod publish;
pub mod query;
pub mod remote_output;
pub mod report;
pub mod results;
mod row_cache;
pub mod runner;
mod session;
pub mod settings;
pub mod sheet_source;
pub mod snapshot;
mod source_columns;
mod sources;
mod sql;
pub mod state;
pub mod test_select;
pub mod unit_tests;
mod units;
pub mod vars;
pub mod watch;
pub mod web;
mod write_checks;

use anyhow::Result;
use std::path::Path;

/// Load pqflow.toml and build the model DAG with its settings applied.
pub fn load_project(project: &Path) -> Result<(config::Config, dag::Dag)> {
    load_project_with(project, &[])
}

/// `load_project` with `--vars key=value` arguments on top of the `[vars]` defaults.
pub fn load_project_with(
    project: &Path,
    cli_vars: &[String],
) -> Result<(config::Config, dag::Dag)> {
    let mut cfg = config::Config::load(project)?;
    cfg.resolved_vars = vars::resolve(&vars::from_config(&cfg.vars)?, cli_vars)?;
    let defaults = settings::ParquetWrite::of_config(&cfg)?;
    let dag = dag::Dag::load(project, &cfg.source_names())?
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
