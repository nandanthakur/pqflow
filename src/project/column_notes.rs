//! Whether `[columns]` fits the sources and models of the project, which `config` doesn't know.
//!
//! Tests: `tests/it/columns.rs`.

use crate::project::config::Config;
use crate::project::dag::Dag;
use anyhow::{bail, Result};

pub(crate) fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    for (table, columns) in &cfg.columns {
        if dag.get(table).is_some() {
            continue;
        }
        if !cfg.sources.contains_key(table) {
            bail!("[columns.{table}] names no source and no model");
        }
        if let Some((column, _)) = columns.iter().find(|(_, notes)| notes.mask.is_some()) {
            bail!(
                "[columns.{table}] {column} has a mask, but '{table}' is a source, which is read \
                 as it is; put the mask on the model that reads it"
            );
        }
    }
    Ok(())
}
