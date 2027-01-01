//! `[metrics.<name>]`: a named aggregate over a source or model, or the ratio of two of them, run
//! by `pqflow metric`.

use crate::engine::query::{self, ensure_own_name, quote_table};
use crate::inputs::work::Work;
use crate::project::config::{Config, Metric};
use crate::project::dag::Dag;
use crate::project::vars;
use crate::util::mistakes::check_all;
use crate::util::sql::quote_ident;
use anyhow::{bail, Result};
use datafusion::prelude::DataFrame;
use std::collections::BTreeSet;

/// The value of each part of a ratio, in a name that no dimension has.
const VALUE: &str = "__pqflow_value";

/// Check every `[metrics.<name>]` entry; the problem names the metric.
pub fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    check_all(&cfg.metrics, |(name, metric)| {
        let valid_name = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        if !valid_name {
            bail!("metric '{name}' has an invalid name: use only letters, digits, '_' and '-'");
        }
        match ratio(metric) {
            Some(parts) => check_ratio(cfg, name, metric, parts),
            None => check_aggregate(cfg, dag, name, metric),
        }
    })
}

/// A metric of one table.
fn check_aggregate(cfg: &Config, dag: &Dag, name: &str, metric: &Metric) -> Result<()> {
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
    Ok(())
}

/// The `numerator` and `denominator` of a metric that sets one of them.
fn ratio(metric: &Metric) -> Option<[Option<&str>; 2]> {
    let parts = [metric.numerator.as_deref(), metric.denominator.as_deref()];
    parts.iter().any(Option::is_some).then_some(parts)
}

fn check_ratio(cfg: &Config, name: &str, metric: &Metric, parts: [Option<&str>; 2]) -> Result<()> {
    let is_set = metric.table.is_some() || metric.expression.is_some();
    if is_set || !metric.dimensions.is_empty() {
        bail!(
            "metric '{name}' sets numerator and denominator, and so can't set table, expression or \
             dimensions: it has those that both metrics have"
        );
    }
    let [Some(numerator), Some(denominator)] = parts else {
        bail!("metric '{name}' needs both a numerator and a denominator");
    };
    for part in [numerator, denominator] {
        let Some(metric) = cfg.metrics.get(part) else {
            bail!("metric '{name}' uses metric '{part}', which is not in [metrics]");
        };
        if ratio(metric).is_some() {
            bail!("metric '{name}' uses metric '{part}', which is a ratio itself");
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

/// The metrics that the metric `name` is made of, each of one table: itself, or the numerator and
/// the denominator.
fn parts<'a>(cfg: &'a Config, name: &'a str) -> Result<Vec<(&'a str, &'a Metric)>> {
    let metric = lookup(cfg, name)?;
    let Some(parts) = ratio(metric) else {
        return Ok(vec![(name, metric)]);
    };
    let parts = parts.into_iter().flatten();
    parts.map(|part| Ok((part, lookup(cfg, part)?))).collect()
}

/// The columns that the metric `name` can be grouped by: for a ratio, those that both parts have.
pub(crate) fn dimensions(cfg: &Config, name: &str) -> Result<Vec<String>> {
    let parts = parts(cfg, name)?;
    let (first, others) = (&parts[0].1.dimensions, &parts[1..]);
    let in_all = |d: &&String| others.iter().all(|(_, part)| part.dimensions.contains(d));
    Ok(first.iter().filter(in_all).cloned().collect())
}

/// The SELECT for the metric `name` grouped by `by`. Checks `by` against its dimensions first;
/// only quoted identifiers come from the command line.
pub fn sql(cfg: &Config, name: &str, by: &[String]) -> Result<String> {
    let parts = parts(cfg, name)?;
    check_by(name, by, &parts, &dimensions(cfg, name)?)?;
    let [numerator, denominator] = parts.as_slice() else {
        return Ok(ordered(aggregate(name, parts[0].1, by), by));
    };
    // Each part is grouped by itself: joined first, a row would count once for each of the other
    // table. A full join keeps a group that only one of them has.
    let [numerator, denominator] =
        [numerator, denominator].map(|(_, metric)| aggregate(VALUE, metric, by));
    let columns = by
        .iter()
        .map(|d| quote_ident(d))
        .map(|column| format!("COALESCE(numerator.{column}, denominator.{column}) AS {column}, "));
    let on = by.iter().map(|d| quote_ident(d)).map(|column| {
        // A NULL is a group too, and the same one in both.
        format!("numerator.{column} IS NOT DISTINCT FROM denominator.{column}")
    });
    let on = on.collect::<Vec<_>>().join(" AND ");
    let join = match by.is_empty() {
        true => format!("CROSS JOIN ({denominator}) AS denominator"),
        false => format!("FULL JOIN ({denominator}) AS denominator ON {on}"),
    };
    let select = format!(
        "SELECT {}CAST(numerator.{VALUE} AS DOUBLE) / \
         NULLIF(CAST(denominator.{VALUE} AS DOUBLE), 0) AS {} FROM ({numerator}) AS numerator {join}",
        columns.collect::<String>(),
        quote_ident(name),
    );
    Ok(ordered(select, by))
}

fn check_by(
    name: &str,
    by: &[String],
    parts: &[(&str, &Metric)],
    dimensions: &[String],
) -> Result<()> {
    let mut seen = BTreeSet::new();
    for dimension in by {
        if !dimensions.contains(dimension) {
            let allowed = match dimensions.is_empty() {
                true => "none".to_string(),
                false => dimensions.join(", "),
            };
            let lacks = |(_, part): &&(&str, &Metric)| !part.dimensions.contains(dimension);
            let why = match parts.iter().find(lacks) {
                Some((part, _)) if parts.len() > 1 => {
                    format!(", as metric '{part}' has no such dimension")
                }
                _ => String::new(),
            };
            bail!(
                "metric '{name}' cannot be grouped by '{dimension}'{why}; allowed dimensions: \
                 {allowed}"
            );
        }
        if !seen.insert(dimension) {
            bail!("--by '{dimension}' was given more than once");
        }
    }
    Ok(())
}

/// The SELECT of a metric of one table, whose value is in the column `alias`.
fn aggregate(alias: &str, metric: &Metric, by: &[String]) -> String {
    let expression = metric.expression.as_deref().unwrap_or_default();
    let table = quote_table(metric.table.as_deref().unwrap_or_default());
    let alias = quote_ident(alias);
    if by.is_empty() {
        return format!("SELECT {expression} AS {alias} FROM {table}");
    }
    let columns = columns(by);
    format!("SELECT {columns}, {expression} AS {alias} FROM {table} GROUP BY {columns}")
}

fn ordered(select: String, by: &[String]) -> String {
    match by.is_empty() {
        true => select,
        false => format!("{select} ORDER BY {}", columns(by)),
    }
}

fn columns(by: &[String]) -> String {
    let columns: Vec<String> = by.iter().map(|d| quote_ident(d)).collect();
    columns.join(", ")
}

/// The rows of the metric `name` grouped by `by`, not computed yet.
pub async fn run(work: &Work<'_>, name: &str, by: &[String]) -> Result<DataFrame> {
    let query = sql(work.config(), name, by)?;
    for (_, metric) in parts(work.config(), name)? {
        let table = metric.table.as_deref().unwrap_or_default();
        ensure_own_name(work, table)?;
        // A built output is read as data, so its model's variables don't apply.
        if let Some(model) = work.dag().get(table).filter(|model| !model.has_output()) {
            vars::check(work.dag(), model)?;
        }
    }
    query::query(work, &query).await
}
