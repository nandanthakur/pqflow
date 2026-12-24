//! Google Sheet sources as DataFusion tables. A sheet is fetched at most once
//! per command: the result, or its error message, is kept in `Sources::fetched`.
//! The reader itself, `google_sheets`, is compiled only with the `google-sheets` feature.
//!
//! A sheet is registered only when what the command plans reads it, so the others are
//! never fetched; `catalog` describes them all. A sheet has no file to measure or
//! watch, so a model that reads one is never skipped.

use crate::config::Config;
use crate::dag::{Dag, Model};
use anyhow::{anyhow, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The rows of sheet source `name`, fetched on the first ask.
pub async fn rows(cfg: &Config, name: &str) -> Result<RecordBatch> {
    let sheet = cfg
        .sources
        .sheet(name)
        .with_context(|| format!("'{name}' is not a Google Sheet source"))?;
    let mut fetched = cfg.sources.fetched.0.lock().await;
    if !fetched.contains_key(name) {
        let result = read(name, sheet).await.map_err(|e| format!("{e:#}"));
        fetched.insert(name.to_string(), result);
    }
    fetched[name].clone().map_err(|message| anyhow!(message))
}

#[cfg(feature = "google-sheets")]
async fn read(name: &str, sheet: &crate::config::SheetSource) -> Result<RecordBatch> {
    crate::google_sheets::fetch(name, sheet).await
}

#[cfg(not(feature = "google-sheets"))]
async fn read(name: &str, _sheet: &crate::config::SheetSource) -> Result<RecordBatch> {
    anyhow::bail!(
        "source '{name}' is a Google Sheet, but this pqflow was built without Google Sheets \
         support; build it with `--features google-sheets`"
    )
}

/// Register sheet source `name` as an in-memory table.
pub async fn register(ctx: &SessionContext, cfg: &Config, name: &str) -> Result<()> {
    let batch = rows(cfg, name).await?;
    let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
    ctx.register_table(name, Arc::new(table))?;
    Ok(())
}

/// What the SQL of `models` reads: other models and sources, by name.
pub fn reads_of<'a>(models: impl IntoIterator<Item = &'a Model>) -> BTreeSet<String> {
    models
        .into_iter()
        .flat_map(|m| m.deps.iter().chain(&m.sources))
        .cloned()
        .collect()
}

/// The sheet sources that reading `tables` needs: the sheets named, and those
/// read through views (a table model is read from its output, not its SQL).
pub fn sheets_read(cfg: &Config, dag: &Dag, tables: &BTreeSet<String>) -> BTreeSet<String> {
    let mut sheets = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut todo: Vec<String> = tables.iter().cloned().collect();
    while let Some(name) = todo.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        if cfg.sources.sheet(&name).is_some() {
            sheets.insert(name);
        } else if let Some(view) = dag.get(&name).filter(|m| !m.has_output()) {
            todo.extend(view.deps.iter().chain(&view.sources).cloned());
        }
    }
    sheets
}

/// Register the sheets `tables` need; the first failure stops the command. A
/// sheet nothing reads is never fetched.
pub async fn register_needed(
    ctx: &SessionContext,
    cfg: &Config,
    dag: &Dag,
    tables: &BTreeSet<String>,
) -> Result<()> {
    for name in sheets_read(cfg, dag, tables) {
        register(ctx, cfg, &name).await?;
    }
    Ok(())
}
