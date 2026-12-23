//! Google Sheet sources as DataFusion tables. A sheet is fetched at most once
//! per command: the result, or its error message, is kept in `Sources::fetched`.
//! The reader itself, `google_sheets`, is compiled only with the `google-sheets` feature.

use crate::config::Config;
use anyhow::{anyhow, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// The rows of sheet source `name`, fetched on the first ask.
pub async fn rows(cfg: &Config, name: &str) -> Result<RecordBatch> {
    let sheet = cfg
        .sources
        .sheets
        .get(name)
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

/// Register every sheet source; the first failure stops the command.
pub async fn register_all(ctx: &SessionContext, cfg: &Config) -> Result<()> {
    for name in cfg.sources.sheets.keys() {
        register(ctx, cfg, name).await?;
    }
    Ok(())
}
