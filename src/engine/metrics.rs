//! `[metrics.<name>]`: a named aggregate over a source or model, run by `pqflow metric`.

use crate::engine::query::{
    context_with_models_for, ensure_own_name, quote_table, tables_of_query,
};
use crate::inputs::work::Work;
use crate::project::config::{Config, Metric};
use crate::project::dag::Dag;
use crate::project::vars;
use crate::util::sql::quote_ident;
use anyhow::{bail, Result};
use datafusion::prelude::DataFrame;
use std::collections::BTreeSet;

/// Check every `[metrics.<name>]` entry; the first problem names the metric.
pub fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    for (name, metric) in &cfg.metrics {
        let valid_name = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        if !valid_name {
            bail!("metric '{name}' has an invalid name: use only letters, digits, '_' and '-'");
        }
        for text in [&metric.table, &metric.expression].into_iter().flatten() {
            if text.contains('$') {
                bail!("metric '{name}' contains '$': metric definitions do not take variables");
            }
        }
        let table = metric.table.as_deref().unwrap_or("");
        if table.trim().is_empty() {
            bail!("metric '{name}' has no table");
        }
        if metric.expression.as_deref().unwrap_or("").trim().is_empty() {
            bail!("metric '{name}' has no expression");
        }
        if !cfg.sources.contains_key(table) && dag.get(table).is_none() {
            bail!("metric '{name}' uses table '{table}', which is neither a model nor a source");
        }
        let mut seen = BTreeSet::new();
        for dimension in &metric.dimensions {
            if dimension.trim().is_empty() {
                bail!("metric '{name}' has an empty dimension");
            }
            if !seen.insert(dimension) {
                bail!("metric '{name}' lists dimension '{dimension}' twice");
            }
        }
    }
    Ok(())
}

pub fn lookup<'a>(cfg: &'a Config, name: &str) -> Result<&'a Metric> {
    if let Some(metric) = cfg.metrics.get(name) {
        return Ok(metric);
    }
    if cfg.metrics.is_empty() {
        bail!("unknown metric '{name}': no metrics are defined in pqflow.toml");
    }
    let known = cfg.metrics.keys().cloned().collect::<Vec<_>>().join(", ");
    bail!("unknown metric '{name}'; known metrics: {known}")
}

/// The SELECT for a metric grouped by `by`. Checks `by` against the metric's
/// dimensions first; only quoted identifiers come from the command line.
pub fn sql(name: &str, metric: &Metric, by: &[String]) -> Result<String> {
    let mut seen = BTreeSet::new();
    for dimension in by {
        if !metric.dimensions.contains(dimension) {
            let allowed = if metric.dimensions.is_empty() {
                "none".to_string()
            } else {
                metric.dimensions.join(", ")
            };
            bail!(
                "metric '{name}' cannot be grouped by '{dimension}'; allowed dimensions: {allowed}"
            );
        }
        if !seen.insert(dimension) {
            bail!("--by '{dimension}' was given more than once");
        }
    }
    let expression = metric.expression.as_deref().unwrap_or_default();
    let table = quote_table(metric.table.as_deref().unwrap_or_default());
    let alias = quote_ident(name);
    if by.is_empty() {
        return Ok(format!("SELECT {expression} AS {alias} FROM {table}"));
    }
    let columns = by
        .iter()
        .map(|d| quote_ident(d))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "SELECT {columns}, {expression} AS {alias} FROM {table} GROUP BY {columns} ORDER BY {columns}"
    ))
}

/// The rows of the metric `name` grouped by `by`, not computed yet.
pub async fn run(work: &Work<'_>, name: &str, by: &[String]) -> Result<DataFrame> {
    let metric = lookup(work.config(), name)?;
    let table = metric.table.as_deref().unwrap_or_default();
    ensure_own_name(work, table)?;
    let query = sql(name, metric, by)?;
    // A built output is read as data, so its model's variables don't apply.
    if let Some(model) = work.dag().get(table).filter(|model| !model.has_output()) {
        vars::check(work.dag(), model)?;
    }
    // The query has the registered name, `events` for the source `Events`, which opens nothing.
    let mut tables = tables_of_query(work.config(), work.dag(), &query)?;
    tables.insert(table.to_string());
    let ctx = context_with_models_for(work, &tables).await?;
    vars::plan_query(&ctx, &query, work.vars()).await
}
