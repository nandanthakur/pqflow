//! Model variables: `[vars]` defaults in pqflow.toml, `--vars key=value`, and
//! `$key` placeholders in model SQL. Values are bound as DataFusion named
//! parameters, never spliced into SQL text.
//!
//! Where a value goes: `Loading::load` resolves the defaults and `--vars` into
//! `Loaded::vars`, and `Dag::with_vars` gives each model its own values and
//! those of the views it reads (`needed_vars`). These are part of the model's
//! fingerprint, only when there are any, so models without variables keep theirs, and
//! the run state records them: an incremental model starts again when one changes. A
//! run calls `check` before it writes anything.

pub use crate::project::config::vars::{from_config, resolve, Value, Values};
pub(crate) use crate::project::config::vars::{in_words, key_of_entry};
pub use crate::util::sql::placeholders;

use crate::project::dag::{Dag, Model};
use crate::project::far_times;
use crate::project::history::with_versions;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{anyhow, Context, Result};
use datafusion::common::ParamValues;
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::scalar::ScalarValue;
use std::collections::{BTreeSet, HashMap};

fn missing(model: &str, key: &str) -> anyhow::Error {
    ErrorKind::InvalidProject.error(anyhow!(
        "model '{model}' uses variable ${key}, which has no default and no --vars value"
    ))
}

/// Fail if `model`, or a view it reads (transitively), uses a variable or a key with no value.
pub fn check(dag: &Dag, model: &Model) -> Result<()> {
    let mut seen = BTreeSet::new();
    let mut todo = vec![model];
    while let Some(next) = todo.pop() {
        if let Some(key) = next.variables.iter().find(|k| !next.vars.contains_key(*k)) {
            return Err(missing(&next.name, key));
        }
        if let Some(why) = &next.missing_key {
            let error = anyhow!("model '{}': {why}", next.name);
            return Err(ErrorKind::InvalidProject.error(error));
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
    let keys = placeholders(sql).context("in the query");
    for key in keys.of_kind(ErrorKind::Sql)? {
        let Some(value) = values.get(&key) else {
            let error =
                anyhow!("the query uses variable ${key}, which has no default and no --vars value");
            return Err(ErrorKind::InvalidProject.error(error));
        };
        params.insert(key, value.scalar());
    }
    Ok(ParamValues::from(params))
}

/// Plan the rows of a model's output, with its variables bound: its SELECT and the columns
/// that `keep_history` adds.
pub(crate) async fn plan_model(ctx: &SessionContext, model: &Model) -> Result<DataFrame> {
    with_versions(model, plan_select(ctx, model).await?)
}

/// Plan a model's SELECT alone, with its variables bound.
pub(crate) async fn plan_select(ctx: &SessionContext, model: &Model) -> Result<DataFrame> {
    let df = far_times::plan(ctx, &model.sql)
        .await
        .with_context(|| format!("planning model '{}'{}", model.name, model.with_functions()))
        .of_kind(ErrorKind::Sql)?;
    bind(df, model)
}

/// Run an ad-hoc query's variables through `query_params` and bind them.
pub async fn plan_query(ctx: &SessionContext, sql: &str, values: &Values) -> Result<DataFrame> {
    let params = query_params(sql, values)?;
    far_times::plan(ctx, sql)
        .await
        .of_kind(ErrorKind::Sql)?
        .with_param_values(params)
        .context("binding the variables of the query")
        .of_kind(ErrorKind::Sql)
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
