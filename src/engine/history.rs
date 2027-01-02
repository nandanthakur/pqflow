//! The schema `pqflow` of a query and a SQL test: what the last runs did, as `keep_runs` keeps them.
//!
//! Tests: `tests/it/run_history.rs`.

use crate::outputs::run_history::{self, KeptModel, KeptRun, KeptTest};
use crate::project::loaded::Loaded;
use crate::project::output_paths::output_root;
use crate::util::sql::quote_ident;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::DFParser;
use datafusion::sql::resolve::resolve_table_references;
use std::collections::BTreeSet;
use std::sync::Arc;

const SCHEMA: &str = "pqflow";
const RUNS: &str = "runs";
const MODELS: &str = "run_models";
const TESTS: &str = "run_tests";

/// The tables of `schema` that `sql` reads, as DataFusion resolves their names.
pub(crate) fn tables_in(schema: &str, sql: &str) -> BTreeSet<String> {
    let statements = DFParser::parse_sql(sql).unwrap_or_default();
    let tables = statements
        .iter()
        .filter_map(|s| resolve_table_references(s, true).ok())
        .flat_map(|(tables, _)| tables);
    let of_schema = tables.filter(|t| t.schema() == Some(schema));
    of_schema.map(|t| t.table().to_string()).collect()
}

/// Register the history in `ctx`, if `sql` reads it.
pub(crate) async fn register(ctx: &SessionContext, loaded: &Loaded, sql: &str) -> Result<()> {
    let tables = tables_in(SCHEMA, sql);
    if tables.is_empty() {
        return Ok(());
    }
    let known = [RUNS, MODELS, TESTS];
    if let Some(unknown) = tables.iter().find(|t| !known.contains(&t.as_str())) {
        bail!(
            "there is no table {SCHEMA}.{}; the ones of pqflow are {SCHEMA}.{RUNS}, \
             {SCHEMA}.{MODELS} and {SCHEMA}.{TESTS}",
            quote_ident(unknown)
        );
    }
    if loaded.config().keep_runs == 0 {
        bail!("no runs are kept: set keep_runs in pqflow.toml, such as keep_runs = 100");
    }
    let runs = run_history::read(ctx, &output_root(loaded)?).await?;
    let schema = MemorySchemaProvider::new();
    for (name, rows) in [
        (RUNS, of_runs(&runs)?),
        (MODELS, of_models(&runs)?),
        (TESTS, of_tests(&runs)?),
    ] {
        let table = MemTable::try_new(rows.schema(), vec![vec![rows]])?;
        schema.register_table(name.to_string(), Arc::new(table))?;
    }
    let options = ctx.state().config().options().catalog.clone();
    let catalog = ctx.catalog(&options.default_catalog);
    let catalog = catalog.context("the session has no catalog")?;
    catalog.register_schema(SCHEMA, Arc::new(schema))?;
    Ok(())
}

fn texts<'a>(values: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(values.collect::<StringArray>())
}

fn numbers(values: impl Iterator<Item = Option<u64>>) -> ArrayRef {
    let values = values.map(|n| i64::try_from(n?).ok());
    Arc::new(values.collect::<Int64Array>())
}

fn times<'a>(values: impl Iterator<Item = &'a str>) -> Result<ArrayRef> {
    let utc = DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into()));
    Ok(cast(&texts(values.map(Some)), &utc)?)
}

fn of_runs(runs: &[KeptRun]) -> Result<RecordBatch> {
    let all = || runs.iter();
    let succeeded: BooleanArray = all().map(|r| Some(r.success)).collect();
    Ok(RecordBatch::try_from_iter_with_nullable([
        ("run_id", texts(all().map(|r| Some(&*r.run_id))), false),
        ("command", texts(all().map(|r| Some(&*r.command))), false),
        ("started_at", times(all().map(|r| &*r.started_at))?, false),
        (
            "elapsed_ms",
            numbers(all().map(|r| Some(r.elapsed_ms))),
            true,
        ),
        ("success", Arc::new(succeeded), false),
        (
            "error_kind",
            texts(all().map(|r| r.error_kind.as_deref())),
            true,
        ),
        ("sample", texts(all().map(|r| r.sample.as_deref())), true),
    ])?)
}

fn of_models(runs: &[KeptRun]) -> Result<RecordBatch> {
    let of = |run| move |model| (run, model);
    let all = || runs.iter().flat_map(|run| run.models.iter().map(of(run)));
    type Of<'a> = (&'a KeptRun, &'a KeptModel);
    let text = |value: fn(Of<'_>) -> &str| texts(all().map(|m| Some(value(m))));
    let number = |value: fn(&KeptModel) -> Option<u64>| numbers(all().map(|(_, m)| value(m)));
    let kinds = texts(all().map(|(_, m)| m.error_kind.as_deref()));
    Ok(RecordBatch::try_from_iter_with_nullable([
        ("run_id", text(|(run, _)| &run.run_id), false),
        (
            "started_at",
            times(all().map(|(run, _)| &*run.started_at))?,
            false,
        ),
        ("name", text(|(_, m)| &m.name), false),
        ("status", text(|(_, m)| &m.status), false),
        ("rows", number(|m| m.rows), true),
        ("bytes", number(|m| m.bytes), true),
        ("elapsed_ms", number(|m| m.elapsed_ms), true),
        ("error_kind", kinds, true),
        ("quarantined", number(|m| m.quarantined), true),
        ("rows_left_out", number(|m| m.rows_left_out), true),
    ])?)
}

fn of_tests(runs: &[KeptRun]) -> Result<RecordBatch> {
    let of = |run| move |test| (run, test);
    let all = || runs.iter().flat_map(|run| run.tests.iter().map(of(run)));
    type Of<'a> = (&'a KeptRun, &'a KeptTest);
    let text = |value: fn(Of<'_>) -> &str| texts(all().map(|t| Some(value(t))));
    Ok(RecordBatch::try_from_iter_with_nullable([
        ("run_id", text(|(run, _)| &run.run_id), false),
        (
            "started_at",
            times(all().map(|(run, _)| &*run.started_at))?,
            false,
        ),
        ("kind", text(|(_, t)| &t.kind), false),
        ("name", text(|(_, t)| &t.name), false),
        ("status", text(|(_, t)| &t.status), false),
        (
            "failing_rows",
            numbers(all().map(|(_, t)| t.failing_rows)),
            true,
        ),
    ])?)
}
