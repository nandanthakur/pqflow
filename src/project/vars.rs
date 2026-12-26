//! Model variables: `[vars]` defaults in pqflow.toml, `--vars key=value`, and
//! `$key` placeholders in model SQL. Values are bound as DataFusion named
//! parameters, never spliced into SQL text.
//!
//! Where a value goes: `load_project_with` resolves the defaults and `--vars` into
//! `Config::resolved_vars`, and `Dag::with_vars` gives each model its own values and
//! those of the views it reads (`needed_vars`). These are part of the model's
//! fingerprint, only when there are any, so models without variables keep theirs, and
//! the run state records them: an incremental model starts again when one changes. A
//! run calls `check` before it writes anything.

pub use crate::project::config::vars::{from_config, resolve, Value, Values};
pub use crate::util::sql::placeholders;

use crate::events::event::Events;
use crate::project::dag::{Dag, Model};
use anyhow::{bail, Context, Result};
use datafusion::common::ParamValues;
use datafusion::prelude::DataFrame;
use datafusion::scalar::ScalarValue;
use std::collections::{BTreeSet, HashMap};

fn missing(model: &str, key: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "model '{model}' uses variable ${key}, which has no default and no --vars value"
    )
}

/// Fail if `model`, or a view it reads (transitively), uses a variable with no value.
pub fn check(dag: &Dag, model: &Model) -> Result<()> {
    let mut seen = BTreeSet::new();
    let mut todo = vec![model];
    while let Some(next) = todo.pop() {
        if let Some(key) = next.variables.iter().find(|k| !next.vars.contains_key(*k)) {
            return Err(missing(&next.name, key));
        }
        for dep in next.deps.iter().filter_map(|d| dag.get(d)) {
            if !dep.has_output() && seen.insert(dep.name.as_str()) {
                todo.push(dep);
            }
        }
    }
    Ok(())
}

/// Bind the model's own variables in its planned SQL.
pub fn bind(df: DataFrame, model: &Model) -> Result<DataFrame> {
    if model.variables.is_empty() {
        return Ok(df);
    }
    if let Some(key) = model
        .variables
        .iter()
        .find(|k| !model.vars.contains_key(*k))
    {
        return Err(missing(&model.name, key));
    }
    let params: HashMap<String, ScalarValue> = model
        .vars
        .iter()
        .map(|(k, v)| (k.clone(), v.scalar()))
        .collect();
    df.with_param_values(ParamValues::from(params))
        .with_context(|| format!("binding the variables of model '{}'", model.name))
}

/// The values an ad-hoc query binds. A variable with no value, or a positional
/// placeholder, is an error.
pub fn query_params(sql: &str, values: &Values) -> Result<ParamValues> {
    let mut params = HashMap::new();
    for key in placeholders(sql).context("in the query")? {
        let Some(value) = values.get(&key) else {
            bail!("the query uses variable ${key}, which has no default and no --vars value");
        };
        params.insert(key, value.scalar());
    }
    Ok(ParamValues::from(params))
}

/// Run an ad-hoc query's variables through `query_params` and bind them.
pub async fn plan_query(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
    values: &Values,
) -> Result<DataFrame> {
    let params = query_params(sql, values)?;
    ctx.sql(sql)
        .await?
        .with_param_values(params)
        .context("binding the variables of the query")
}

/// The `--vars` keys no model uses (nor `query`, when given).
pub fn unused_keys(args: &[String], dag: &Dag, query: Option<&str>) -> Vec<String> {
    let mut used: BTreeSet<String> = dag
        .models()
        .iter()
        .flat_map(|m| m.variables.iter().cloned())
        .collect();
    if let Some(sql) = query {
        used.extend(placeholders(sql).unwrap_or_default());
    }
    args.iter()
        .filter_map(|a| a.split_once('=').map(|(k, _)| k.to_string()))
        .filter(|k| !used.contains(k))
        .collect()
}

/// Warn about each `--vars` key that nothing uses.
pub fn warn_unused(args: &[String], dag: &Dag, query: Option<&str>, events: &Events) {
    for key in unused_keys(args, dag, query) {
        events.warn(format!("--vars key '{key}' is not used by any model"));
    }
}
