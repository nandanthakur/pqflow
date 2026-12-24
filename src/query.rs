//! Reading what is built: ad-hoc queries and plans over sources and model outputs.

use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::output_paths::{model_output, output_root};
use crate::outputs::{register_model, register_view};
use crate::sheet_source;
use crate::sources::context;
use crate::state;
use crate::vars;
use anyhow::{Context, Result};
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;
use std::collections::BTreeSet;
use std::path::Path;

/// The indented physical plan of a model's SELECT.
pub(crate) async fn explain_model(ctx: &SessionContext, model: &Model) -> Result<String> {
    let plan = vars::bind(
        ctx.sql(&model.sql)
            .await
            .with_context(|| format!("planning model '{}'", model.name))?,
        model,
    )?
    .create_physical_plan()
    .await
    .with_context(|| format!("building the physical plan of model '{}'", model.name))?;
    let text = displayable(plan.as_ref()).indent(true).to_string();
    Ok(text)
}

/// A model's physical plan, planned against sources and the model outputs
/// built so far (its inputs must exist).
pub async fn explain(project: &Path, cfg: &Config, dag: &Dag, name: &str) -> Result<String> {
    let model = dag
        .get(name)
        .with_context(|| format!("unknown model '{name}'"))?;
    let ctx = context_with_models(project, cfg, dag).await?;
    explain_model(&ctx, model).await
}

/// A context with every source and every model output built so far. Sheets
/// are fetched only if a model reads them.
pub async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    context_with_models_for(project, cfg, dag, &sheet_source::reads_of(dag.models())).await
}

/// `context_with_models`, fetching only the sheets that reading `tables` needs.
pub async fn context_with_models_for(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    let ctx = context(project, cfg).await?;
    sheet_source::register_needed(&ctx, cfg, dag, tables).await?;
    let state = state::read_saved(&ctx, &output_root(project, cfg)?).await?;
    for model in dag.models().iter().filter(|m| m.has_output()) {
        let out = model_output(project, cfg, model)?;
        if out.exists(&ctx).await? {
            let sorted = state.built_as_defined(model);
            register_model(&ctx, model, &out, sorted, state.output_list(&model.name)).await?;
        }
    }
    // A view that does not plan (an input is not built) stays unregistered, so
    // queries that do not name it still work.
    for model in dag.models().iter().filter(|m| !m.has_output()) {
        let _ = register_view(&ctx, model).await;
    }
    Ok(ctx)
}

pub async fn query(project: &Path, cfg: &Config, dag: &Dag, sql: &str) -> Result<()> {
    // A query that does not parse is reported by the planner below.
    let tables = crate::dag::table_refs(sql).unwrap_or_default();
    let ctx = context_with_models_for(project, cfg, dag, &tables).await?;
    vars::plan_query(&ctx, sql, &cfg.resolved_vars)
        .await?
        .show()
        .await?;
    Ok(())
}
