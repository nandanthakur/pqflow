//! Reading what is built: ad-hoc queries and plans over sources and model outputs.

use crate::config::Config;
use crate::dag::{statement_refs, Dag, Model};
use crate::output_paths::output_root;
use crate::outputs::{register_view, Output};
use crate::sources::{self, output_context, reads_of};
use crate::state;
use crate::vars;
use anyhow::{Context, Result};
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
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
    let ctx = context_with_models_for(project, cfg, dag, &reads_of([model])).await?;
    explain_model(&ctx, model).await
}

/// Every model output built so far, and the sources each caller asks for: a
/// command that reads several sets of tables opens each source once.
pub struct Reader<'a> {
    project: &'a Path,
    pub(crate) cfg: &'a Config,
    pub(crate) dag: &'a Dag,
    /// Made by the first `context`.
    ctx: Option<SessionContext>,
}

impl<'a> Reader<'a> {
    pub fn new(project: &'a Path, cfg: &'a Config, dag: &'a Dag) -> Self {
        Self {
            project,
            cfg,
            dag,
            ctx: None,
        }
    }

    /// The context, with the sources that reading `tables` needs.
    pub async fn context(&mut self, tables: &BTreeSet<String>) -> Result<SessionContext> {
        let (project, cfg, dag) = (self.project, self.cfg, self.dag);
        let ctx = match &self.ctx {
            Some(ctx) => ctx.clone(),
            None => output_context(project, cfg, None)?,
        };
        sources::open(&ctx, project, cfg, dag, tables).await?;
        if self.ctx.is_none() {
            let state = state::read_saved(&ctx, &output_root(project, cfg)?).await?;
            for model in dag.models().iter().filter(|m| m.has_output()) {
                let output = Output::saved(project, cfg, &state, model)?;
                output.register(&ctx, state.built_as_defined(model)).await?;
            }
        }
        // A view that does not plan (an input is not built, or its source is not
        // opened) stays unregistered, so queries that do not name it still work.
        for model in dag.models().iter().filter(|m| !m.has_output()) {
            if !ctx.table_exist(model.name.as_str())? {
                let _ = register_view(&ctx, model).await;
            }
        }
        self.ctx = Some(ctx.clone());
        Ok(ctx)
    }
}

/// A context with every source and every model output built so far. Sheets are
/// fetched only if a model reads them.
pub async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    let mut tables = reads_of(dag.models());
    tables.extend(unfetched_sources(cfg));
    context_with_models_for(project, cfg, dag, &tables).await
}

/// `context_with_models`, opening only the sources that reading `tables` needs.
pub async fn context_with_models_for(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    Reader::new(project, cfg, dag).context(tables).await
}

/// Every source but the sheets, which would be fetched.
fn unfetched_sources(cfg: &Config) -> BTreeSet<String> {
    let sources = cfg.sources.iter().filter(|(_, s)| s.sheet().is_none());
    sources.map(|(name, _)| name.clone()).collect()
}

/// The tables an ad-hoc query reads. `SHOW TABLES` lists what is registered, so
/// it needs the sources too.
pub(crate) fn tables_of_query(cfg: &Config, sql: &str) -> Result<BTreeSet<String>> {
    // DataFusion's own parser, which knows its `COPY` and `EXPLAIN`. A query
    // that does not parse is reported by the planner.
    let statements = DFParser::parse_sql(sql).unwrap_or_default();
    let mut tables = BTreeSet::new();
    for statement in &statements {
        let shows = matches!(statement, Statement::Statement(s) if matches!(**s, SqlStatement::ShowTables { .. }));
        if shows {
            tables.extend(unfetched_sources(cfg));
        }
        tables.extend(statement_refs(statement)?);
    }
    Ok(tables)
}

pub async fn query(project: &Path, cfg: &Config, dag: &Dag, sql: &str) -> Result<()> {
    let tables = tables_of_query(cfg, sql)?;
    let ctx = context_with_models_for(project, cfg, dag, &tables).await?;
    vars::plan_query(&ctx, sql, &cfg.resolved_vars)
        .await?
        .show()
        .await?;
    Ok(())
}
