//! Reading what is built: ad-hoc queries and plans over sources and model outputs.

use crate::connectors::sources::{self, output_context, reads_of};
use crate::outputs::output::{register_view, Output};
use crate::outputs::state::{self, State};
use crate::project::config::{Config, Source};
use crate::project::dag::{models_read, statement_refs, Dag, Model};
use crate::project::output_paths::output_root;
use crate::project::vars;
use anyhow::{Context, Result};
use datafusion::common::TableReference;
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

/// The model's optimised logical plan, indented. The model is registered as a
/// view afterwards so later models read it by name.
pub(crate) async fn plan_as_view(ctx: &SessionContext, model: &Model) -> Result<String> {
    let df = vars::bind(
        ctx.sql(&model.sql)
            .await
            .with_context(|| format!("planning model '{}'", model.name))?,
        model,
    )?;
    let plan = df
        .clone()
        .into_optimized_plan()
        .with_context(|| format!("optimising model '{}'", model.name))?;
    ctx.register_table(model.name.as_str(), df.into_view())
        .with_context(|| format!("registering view '{}'", model.name))?;
    Ok(format!("{}\n", plan.display_indent()))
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

/// The model outputs and the sources that each caller asks for: a command that reads
/// several sets of tables opens each of them once. Registering an output lists its files
/// and reads their footers, so one that nothing reads is left alone.
pub struct Reader<'a> {
    project: &'a Path,
    pub(crate) cfg: &'a Config,
    pub(crate) dag: &'a Dag,
    /// Made by the first `context`, with the run state as it was then.
    opened: Option<(SessionContext, State)>,
}

impl<'a> Reader<'a> {
    pub fn new(project: &'a Path, cfg: &'a Config, dag: &'a Dag) -> Self {
        Self {
            project,
            cfg,
            dag,
            opened: None,
        }
    }

    /// The context, with the sources and the built outputs that reading `tables` needs,
    /// through views too, and those of earlier calls.
    pub async fn context(&mut self, tables: &BTreeSet<String>) -> Result<SessionContext> {
        let (project, cfg, dag) = (self.project, self.cfg, self.dag);
        let (ctx, state) = match &self.opened {
            Some(opened) => opened,
            None => {
                let ctx = output_context(project, cfg, None)?;
                let state = state::read_saved(&ctx, &output_root(project, cfg)?).await?;
                self.opened.insert((ctx, state))
            }
        };
        let tables = with_registered_names(dag, tables);
        sources::open(ctx, project, cfg, dag, &tables).await?;
        let read = models_read(dag, &tables);
        for model in read.into_iter().filter(|m| m.has_output()) {
            if !ctx.table_exist(model.name.as_str())? {
                let output = Output::saved(project, cfg, state, model)?;
                output.register(ctx, state.built_as_defined(model)).await?;
            }
        }
        // A view that does not plan (an input is not built, or was not asked for)
        // stays unregistered, so queries that do not name it still work.
        for model in dag.models().iter().filter(|m| !m.has_output()) {
            if !ctx.table_exist(model.name.as_str())? {
                let _ = register_view(ctx, model).await;
            }
        }
        Ok(ctx.clone())
    }
}

/// `tables`, and the models that DataFusion registers under one of those names: `Top` is
/// registered as `top`, which is what an unquoted `Top` in a query reads.
fn with_registered_names(dag: &Dag, tables: &BTreeSet<String>) -> BTreeSet<String> {
    let registered = |m: &&Model| tables.contains(TableReference::from(m.name.as_str()).table());
    let models = dag.models().iter().filter(registered);
    let names = models.map(|m| m.name.clone());
    names.chain(tables.iter().cloned()).collect()
}

/// A context with every source and every model output built so far. Sheets are
/// fetched only if a model reads them.
pub async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    let mut tables = reads_of(dag.models());
    tables.extend(listed_sources(cfg));
    tables.extend(outputs(dag));
    context_with_models_for(project, cfg, dag, &tables).await
}

/// `context_with_models`, with only the sources and the outputs that reading `tables` needs.
pub async fn context_with_models_for(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    Reader::new(project, cfg, dag).context(tables).await
}

/// Every source but those that opening would read whole.
fn listed_sources(cfg: &Config) -> BTreeSet<String> {
    let reads_all = |s: &Source| s.connector().is_some_and(|c| c.source.reads_on_open());
    let sources = cfg.sources.iter().filter(|(_, s)| !reads_all(s));
    sources.map(|(name, _)| name.clone()).collect()
}

/// Every model with an output. The views are left out: what one reads may be a sheet.
fn outputs(dag: &Dag) -> BTreeSet<String> {
    let models = dag.models().iter().filter(|m| m.has_output());
    models.map(|m| m.name.clone()).collect()
}

/// The tables an ad-hoc query reads. `SHOW TABLES` lists what is registered, so
/// it needs every source and output.
pub(crate) fn tables_of_query(cfg: &Config, dag: &Dag, sql: &str) -> Result<BTreeSet<String>> {
    // DataFusion's own parser, which knows its `COPY` and `EXPLAIN`. A query
    // that does not parse is reported by the planner.
    let statements = DFParser::parse_sql(sql).unwrap_or_default();
    let mut tables = BTreeSet::new();
    for statement in &statements {
        let shows = matches!(statement, Statement::Statement(s) if matches!(**s, SqlStatement::ShowTables { .. }));
        if shows {
            tables.extend(listed_sources(cfg));
            tables.extend(outputs(dag));
        }
        tables.extend(statement_refs(statement)?);
    }
    Ok(tables)
}

/// The rows of `sql` over the sources and the built outputs, not computed yet.
pub async fn query(project: &Path, cfg: &Config, dag: &Dag, sql: &str) -> Result<DataFrame> {
    let tables = tables_of_query(cfg, dag, sql)?;
    let ctx = context_with_models_for(project, cfg, dag, &tables).await?;
    vars::plan_query(&ctx, sql, &cfg.resolved_vars).await
}
