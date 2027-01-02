//! Reading what is built: ad-hoc queries and plans over sources and model outputs.

use crate::inputs::sources::{self, output_context, reads_of};
use crate::inputs::work::Work;
use crate::outputs::output::{register_view, Output};
use crate::outputs::state::{self, State};
use crate::project::config::{Config, Source};
use crate::project::dag::{models_read, statement_refs, Dag, Model};
use crate::project::loaded::Loaded;
use crate::project::output_paths::{output_root, quarantine_file};
use crate::project::vars;
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::sql::quote_ident;
use anyhow::{bail, Context, Result};
use datafusion::catalog::MemorySchemaProvider;
use datafusion::common::TableReference;
use datafusion::physical_plan::displayable;
use datafusion::prelude::*;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The indented physical plan of a model's SELECT.
pub(crate) async fn explain_model(ctx: &SessionContext, model: &Model) -> Result<String> {
    let plan = vars::plan_model(ctx, model)
        .await?
        .create_physical_plan()
        .await
        .with_context(|| format!("building the physical plan of model '{}'", model.name))?;
    let text = displayable(plan.as_ref()).indent(true).to_string();
    Ok(text)
}

/// The model's optimised logical plan, indented. The model is registered as a
/// view afterwards so later models read it by name.
pub(crate) async fn plan_as_view(ctx: &SessionContext, model: &Model) -> Result<String> {
    let df = vars::plan_model(ctx, model).await?;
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
pub async fn explain(work: &Work<'_>, name: &str) -> Result<String> {
    let model = work
        .dag()
        .get(name)
        .with_context(|| format!("unknown model '{name}'"))?;
    let ctx = context_with_models_for(work, &reads_of([model])).await?;
    explain_model(&ctx, model).await
}

/// The model outputs and the sources that each caller asks for: a command that reads
/// several sets of tables opens each of them once. Registering an output lists its files
/// and reads their footers, so one that nothing reads is left alone.
pub struct Reader<'a> {
    pub(crate) work: &'a Work<'a>,
    /// Made by the first `context`, with the run state as it was then.
    opened: Option<(SessionContext, State)>,
}

impl<'a> Reader<'a> {
    pub fn new(work: &'a Work<'a>) -> Self {
        Self { work, opened: None }
    }

    /// The context, with the sources and the built outputs that reading `tables` needs,
    /// through views too, and those of earlier calls.
    pub async fn context(&mut self, tables: &BTreeSet<String>) -> Result<SessionContext> {
        let work = self.work;
        let (ctx, state) = match &self.opened {
            Some(opened) => opened,
            None => {
                let ctx = output_context(work, None)?;
                let state = state::read_saved(&ctx, &output_root(work)?).await?;
                self.opened.insert((ctx, state))
            }
        };
        sources::open(ctx, work, tables).await?;
        let read = models_read(work.dag(), tables);
        for model in read.into_iter().filter(|m| m.has_output()) {
            if !ctx.table_exist(model.name.as_str())? {
                let output = Output::saved(work, state, model)?;
                output.register(ctx, state.built_as_defined(model)).await?;
            }
        }
        // A view that does not plan (an input is not built, or was not asked for)
        // stays unregistered, so queries that do not name it still work.
        for model in work.dag().models().iter().filter(|m| !m.has_output()) {
            if !ctx.table_exist(model.name.as_str())? {
                let _ = register_view(ctx, model).await;
            }
        }
        Ok(ctx.clone())
    }
}

/// The name of a source or a model as a query has to write it: `Top` is registered as `top`,
/// but `My-Top`, which is no identifier, as it is.
pub(crate) fn quote_table(name: &str) -> String {
    let parts = TableReference::from(name).to_vec();
    let quoted: Vec<String> = parts.iter().map(|part| quote_ident(part)).collect();
    quoted.join(".")
}

/// Fails when `table` has the registered name of another model or source, as `Top` has that of
/// `top`: a query could read the wrong one. A name that is registered as it is written is
/// left alone.
pub(crate) fn ensure_own_name(loaded: &Loaded, table: &str) -> Result<()> {
    let registered = quote_table(table);
    if registered == quote_ident(table) {
        return Ok(());
    }
    let models = loaded.dag().models().iter().map(|m| &m.name);
    let mut names = models.chain(loaded.config().sources.keys());
    if let Some(other) = names.find(|n| *n != table && quote_table(n) == registered) {
        bail!("'{table}' and '{other}' are the same table name in SQL; rename one");
    }
    Ok(())
}

/// A context with every source and every model output built so far. Sheets are
/// fetched only if a model reads them.
pub async fn context_with_models(work: &Work<'_>) -> Result<SessionContext> {
    let mut tables = reads_of(work.dag().models());
    tables.extend(listed_sources(work.config()));
    tables.extend(outputs(work.dag()));
    context_with_models_for(work, &tables).await
}

/// `context_with_models`, with only the sources and the outputs that reading `tables` needs.
pub async fn context_with_models_for(
    work: &Work<'_>,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    Reader::new(work).context(tables).await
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
pub(crate) fn tables_of_query(loaded: &Loaded, sql: &str) -> Result<BTreeSet<String>> {
    // DataFusion's own parser, which knows its `COPY` and `EXPLAIN`. A query
    // that does not parse is reported by the planner.
    let statements = DFParser::parse_sql(sql).unwrap_or_default();
    let mut tables = BTreeSet::new();
    for statement in &statements {
        let shows = matches!(statement, Statement::Statement(s) if matches!(**s, SqlStatement::ShowTables { .. }));
        if shows {
            tables.extend(listed_sources(loaded.config()));
            tables.extend(outputs(loaded.dag()));
        }
        tables.extend(loaded.names_read(&statement_refs(statement)?)?);
    }
    Ok(tables)
}

/// The schema of the rows in quarantine: `quarantine.orders` has those of the model `orders`.
const QUARANTINE: &str = "quarantine";

/// The tables of `QUARANTINE` that `sql` reads, as DataFusion resolves their names.
pub(crate) fn quarantines_read(sql: &str) -> BTreeSet<String> {
    let statements = DFParser::parse_sql(sql).unwrap_or_default();
    let tables = statements
        .iter()
        .filter_map(|s| resolve_table_references(s, true).ok())
        .flat_map(|(tables, _)| tables);
    let of_schema = tables.filter(|t| t.schema() == Some(QUARANTINE));
    of_schema.map(|t| t.table().to_string()).collect()
}

/// Register the rows in quarantine that `sql` reads.
async fn register_quarantines(ctx: &SessionContext, work: &Work<'_>, sql: &str) -> Result<()> {
    let tables = quarantines_read(sql);
    if tables.is_empty() {
        return Ok(());
    }
    let catalog = ctx
        .state()
        .config()
        .options()
        .catalog
        .default_catalog
        .clone();
    let catalog = ctx
        .catalog(&catalog)
        .context("the session has no catalog")?;
    catalog.register_schema(QUARANTINE, Arc::new(MemorySchemaProvider::new()))?;
    for table in tables {
        let names = work.names_read(&BTreeSet::from([table.clone()]))?;
        let model = names.iter().find_map(|name| work.dag().get(name));
        let Some(model) = model else {
            bail!("{QUARANTINE}.{table}: '{table}' is not a model");
        };
        let name = &model.name;
        let file = quarantine_file(&output_root(work)?, name);
        if !file.is_file(ctx).await? {
            match model.quarantine.rules.is_empty() {
                true => bail!(
                    "model '{name}' has nothing in quarantine: none of its checks in \
                     [tests.{name}] has severity = \"quarantine\""
                ),
                false => bail!("model '{name}' has not been built; run `pqflow run` first"),
            }
        }
        let rows = ctx
            .read_parquet(file.url(), ParquetReadOptions::default())
            .await
            .with_context(|| format!("reading the quarantine of model '{name}'"))?;
        ctx.register_table(TableReference::partial(QUARANTINE, table), rows.into_view())?;
    }
    Ok(())
}

/// The rows of `sql` over the sources and the built outputs, not computed yet.
pub async fn query(work: &Work<'_>, sql: &str) -> Result<DataFrame> {
    let sql = &work
        .config()
        .functions
        .expanded(sql)
        .of_kind(ErrorKind::Sql)?;
    let tables = tables_of_query(work, sql)?;
    let ctx = context_with_models_for(work, &tables).await?;
    register_quarantines(&ctx, work, sql).await?;
    vars::plan_query(&ctx, sql, work.vars()).await
}
