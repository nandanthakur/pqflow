//! `[unit_tests.<name>]`: run one model's SQL against hand-written rows held in
//! memory, and compare the output with the expected rows. No data files and
//! nothing under `output_dir` are read.
//!
//! Each case has a session of its own. The given rows are cast from text to the
//! column types of the real table, or to types taken from the TOML values when those
//! aren't known, and only the tested model's SQL runs: the models it reads are given
//! as rows too. Rows are compared as text, in any order unless `ordered` is set.

use crate::engine::query::plan_as_view;
use crate::inputs::sources::{base_context, register_file};
use crate::project::config::{Config, Source, UnitTest};
use crate::project::dag::{Dag, Model};
use crate::project::loaded::Loaded;
use crate::project::selector::Selector;
use crate::project::session::project_session;
use crate::project::vars;
use crate::storage::location::Location;
use crate::util::mistakes::check_all;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

type Row = BTreeMap<String, toml::Value>;

#[derive(Debug)]
pub struct Outcome {
    pub name: String,
    pub model: String,
    /// The detail lines of a failure.
    pub failure: Option<String>,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.failure.is_none()
    }
}

/// A local date is the only TOML datetime a cell may hold.
fn is_local_date(value: &toml::value::Datetime) -> bool {
    value.date.is_some() && value.time.is_none() && value.offset.is_none()
}

fn check_cells(name: &str, what: &str, rows: &[Row]) -> Result<()> {
    for row in rows {
        for (column, value) in row {
            let ok = match value {
                toml::Value::String(_)
                | toml::Value::Integer(_)
                | toml::Value::Float(_)
                | toml::Value::Boolean(_) => true,
                toml::Value::Datetime(d) => is_local_date(d),
                toml::Value::Array(_) | toml::Value::Table(_) => false,
            };
            if !ok {
                bail!(
                    "unit test '{name}': {what} column '{column}' holds {value}, which is not a \
                     string, integer, float, boolean or local date"
                );
            }
        }
    }
    Ok(())
}

/// Check every `[unit_tests.<name>]` entry; the first problem names the test.
pub fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    check_all(&cfg.unit_tests, |(name, test)| {
        let model_name = test.model.as_deref().unwrap_or("");
        if model_name.trim().is_empty() {
            bail!("unit test '{name}' has no model");
        }
        let Some(model) = dag.get(model_name) else {
            bail!("unit test '{name}' uses model '{model_name}', which is not a model");
        };
        let Some(expect) = &test.expect else {
            bail!("unit test '{name}' has no expect");
        };
        for table in test.given.keys() {
            if !reads(model, table) {
                bail!(
                    "unit test '{name}' gives table '{table}', which model '{model_name}' does not read"
                );
            }
        }
        for (table, rows) in &test.given {
            check_cells(name, &format!("given '{table}'"), rows)?;
        }
        check_cells(name, "expect", expect)
    })
}

fn reads(model: &Model, table: &str) -> bool {
    model.deps.iter().chain(&model.sources).any(|t| t == table)
}

/// What is known about a table's columns before a case runs.
enum Known {
    Schema(SchemaRef),
    /// A source with files that could not be read.
    Unreadable(String),
    /// Nothing to go on: types come from the TOML values.
    Nothing,
}

/// The schema of every table a test reads, from source files and from planning
/// the models in run order; only the tested models and what is upstream of them are
/// looked at. Nothing is registered in the cases' sessions.
async fn schemas(loaded: &Loaded) -> Result<HashMap<String, Known>> {
    let ctx = base_context(loaded)?;
    let mut needed = BTreeSet::new();
    for tested in loaded
        .config()
        .unit_tests
        .values()
        .filter_map(|t| t.model.as_ref())
    {
        needed.extend(loaded.dag().select(&Selector {
            name: tested.clone(),
            upstream: true,
            downstream: false,
        })?);
    }
    let models = || {
        loaded
            .dag()
            .models()
            .iter()
            .filter(|m| needed.contains(&m.name))
    };
    let sources: BTreeSet<&String> = models().flat_map(|m| &m.sources).collect();
    let mut known = HashMap::new();
    for (name, source) in loaded
        .config()
        .sources
        .iter()
        .filter(|(n, _)| sources.contains(n))
    {
        let Source::File(file) = source else {
            known.insert(name.clone(), Known::Nothing);
            continue;
        };
        let loc = Location::parse(loaded.root(), &file.path)
            .with_context(|| format!("source '{name}'"))?;
        let found = async {
            // Never read over the network: types come from the TOML values.
            if loc.is_web() {
                return Ok(None);
            }
            let newest = loc.newest_modified(&ctx, |below| file.reads(below));
            if !loc.exists(&ctx).await? || newest.await?.is_none() {
                return Ok(None);
            }
            let single_file = loc.is_file(&ctx).await?;
            register_file(&ctx, name, file, &loc.url(), single_file).await?;
            Ok::<_, anyhow::Error>(Some(
                ctx.table(name.as_str()).await?.schema().inner().clone(),
            ))
        }
        .await;
        known.insert(
            name.clone(),
            match found {
                Ok(Some(schema)) => Known::Schema(schema),
                Ok(None) => Known::Nothing,
                Err(e) => Known::Unreadable(format!("reading source '{name}': {e:#}")),
            },
        );
    }
    for model in models() {
        // A model that does not plan is typed from the TOML values instead.
        let entry = match plan_as_view(&ctx, model).await {
            Ok(_) => match ctx.table(model.name.as_str()).await {
                Ok(df) => Known::Schema(df.schema().inner().clone()),
                Err(_) => Known::Nothing,
            },
            Err(_) => Known::Nothing,
        };
        known.insert(model.name.clone(), entry);
    }
    Ok(known)
}

/// Run every unit test in name order. A case that fails to build or plan is a
/// failed outcome; the others still run.
pub async fn run(loaded: &Loaded) -> Result<Vec<Outcome>> {
    if loaded.config().unit_tests.is_empty() {
        return Ok(Vec::new());
    }
    let known = schemas(loaded).await?;
    let mut outcomes = Vec::with_capacity(loaded.config().unit_tests.len());
    for (name, test) in &loaded.config().unit_tests {
        let model = loaded
            .dag()
            .get(test.model.as_deref().unwrap_or_default())
            .ok_or_else(|| anyhow!("unit test '{name}': unknown model"))?;
        let failure = match run_case(loaded, test, model, &known).await {
            Ok(failure) => failure,
            Err(e) => Some(format!(
                "{:#}",
                e.context(format!("unit test '{name}' (model '{}')", model.name))
            )),
        };
        outcomes.push(Outcome {
            name: name.clone(),
            model: model.name.clone(),
            failure,
        });
    }
    Ok(outcomes)
}

/// The kind of a TOML cell, which decides the type of an inferred column.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Int,
    Float,
    Bool,
    Date,
}

fn kind(value: &toml::Value) -> Kind {
    match value {
        toml::Value::Integer(_) => Kind::Int,
        toml::Value::Float(_) => Kind::Float,
        toml::Value::Boolean(_) => Kind::Bool,
        toml::Value::Datetime(_) => Kind::Date,
        _ => Kind::Text,
    }
}

fn cell_text(value: &toml::Value) -> String {
    match value {
        toml::Value::String(s) => s.clone(),
        toml::Value::Datetime(d) => d.to_string(),
        other => other.to_string(),
    }
}

fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The columns of a given table: the real schema's, else typed from the values.
fn table_columns(
    table: &str,
    known: Option<&Known>,
    rows: &[Row],
) -> Result<Vec<(String, DataType)>> {
    match known {
        Some(Known::Unreadable(why)) => bail!("{why}"),
        Some(Known::Schema(schema)) => {
            let names: BTreeSet<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            for row in rows {
                let keys: BTreeSet<&str> = row.keys().map(String::as_str).collect();
                if keys != names {
                    bail!(
                        "table '{table}': a row has columns {keys:?}, but the table has {names:?}"
                    );
                }
            }
            Ok(schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect())
        }
        _ => {
            let Some(first) = rows.first() else {
                bail!("table '{table}' has no rows and no schema to type its columns");
            };
            let names: BTreeSet<&String> = first.keys().collect();
            if rows
                .iter()
                .any(|r| r.keys().collect::<BTreeSet<_>>() != names)
            {
                bail!("table '{table}': rows do not all have the same columns");
            }
            names
                .into_iter()
                .map(|column| {
                    let kinds: BTreeSet<u8> = rows.iter().map(|r| kind(&r[column]) as u8).collect();
                    let has = |k: Kind| kinds.contains(&(k as u8));
                    let data_type = match (kinds.len(), has(Kind::Int) && has(Kind::Float)) {
                        (1, _) if has(Kind::Text) => DataType::Utf8,
                        (1, _) if has(Kind::Int) => DataType::Int64,
                        (1, _) if has(Kind::Float) => DataType::Float64,
                        (1, _) if has(Kind::Bool) => DataType::Boolean,
                        (1, _) => DataType::Date32,
                        (2, true) => DataType::Float64,
                        _ => bail!("table '{table}' column '{column}' mixes value types"),
                    };
                    Ok((column.clone(), data_type))
                })
                .collect()
        }
    }
}

/// One array per column, each value cast from its text to the column's type in SQL.
async fn typed_columns(
    ctx: &SessionContext,
    rows: &[Row],
    columns: &[(String, DataType)],
) -> Result<Vec<ArrayRef>> {
    let mut arrays = Vec::with_capacity(columns.len());
    for (column, data_type) in columns {
        let target = quote_literal(&data_type.to_string());
        let sql = if rows.is_empty() {
            format!("SELECT arrow_cast(NULL, {target}) AS v WHERE false")
        } else {
            let values = rows
                .iter()
                .map(|r| format!("({})", quote_literal(&cell_text(&r[column]))))
                .collect::<Vec<_>>()
                .join(", ");
            format!("SELECT arrow_cast(c, {target}) AS v FROM (VALUES {values}) AS t(c)")
        };
        let batches = ctx
            .sql(&sql)
            .await
            .with_context(|| format!("column '{column}'"))?
            .collect()
            .await
            .with_context(|| format!("column '{column}' does not fit {data_type}"))?;
        let parts: Vec<ArrayRef> = batches.iter().map(|b| b.column(0).clone()).collect();
        let array = if parts.is_empty() {
            new_empty_array(data_type)
        } else {
            let refs: Vec<&dyn datafusion::arrow::array::Array> =
                parts.iter().map(|a| a.as_ref()).collect();
            concat(&refs)?
        };
        arrays.push(array);
    }
    Ok(arrays)
}

fn render_rows(names: &[String], arrays: &[ArrayRef], count: usize) -> Result<Vec<String>> {
    (0..count)
        .map(|i| {
            let cells = names
                .iter()
                .zip(arrays)
                .map(|(n, a)| {
                    let value = if a.is_null(i) {
                        "NULL".to_string()
                    } else {
                        array_value_to_string(a, i)?
                    };
                    Ok(format!("{n}: {value}"))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("{{{}}}", cells.join(", ")))
        })
        .collect()
}

/// `Ok(None)` when the case passes, `Ok(Some(detail))` when the rows differ.
async fn run_case(
    loaded: &Loaded,
    test: &UnitTest,
    model: &Model,
    known: &HashMap<String, Known>,
) -> Result<Option<String>> {
    let ctx = project_session(loaded.config(), None)?;
    for table in model.deps.iter().chain(&model.sources) {
        let Some(rows) = test.given.get(table) else {
            bail!("no given rows for table '{table}'");
        };
        let columns = table_columns(table, known.get(table), rows)
            .with_context(|| format!("given table '{table}'"))?;
        let arrays = typed_columns(&ctx, rows, &columns)
            .await
            .with_context(|| format!("given table '{table}'"))?;
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, t)| datafusion::arrow::datatypes::Field::new(n, t.clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            arrays,
            &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?;
        let mem = MemTable::try_new(schema, vec![vec![batch]])?;
        ctx.register_table(table.as_str(), Arc::new(mem))?;
    }
    let df = vars::plan_select(&ctx, model).await?;
    let out_schema = df.schema().inner().clone();
    let batches = df.collect().await.context("running the model")?;
    let names: Vec<String> = out_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let expect = test.expect.as_deref().unwrap_or_default();
    if let Some(row) = expect
        .iter()
        .find(|r| r.len() != names.len() || r.keys().any(|k| !names.contains(k)))
    {
        let have: BTreeSet<&str> = row.keys().map(String::as_str).collect();
        if let Some(missing) = names.iter().find(|n| !have.contains(n.as_str())) {
            bail!("expected rows lack output column '{missing}'");
        }
        if let Some(extra) = have.iter().find(|k| !names.iter().any(|n| n == *k)) {
            bail!("expected rows have column '{extra}', which the model does not output");
        }
    }

    let columns: Vec<(String, DataType)> = out_schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect();
    let expected_arrays = typed_columns(&ctx, expect, &columns)
        .await
        .context("expected rows")?;
    let expected = render_rows(&names, &expected_arrays, expect.len())?;
    let mut actual = Vec::new();
    for batch in &batches {
        actual.extend(render_rows(&names, batch.columns(), batch.num_rows())?);
    }
    Ok(diff(&expected, &actual, test.ordered))
}

fn diff(expected: &[String], actual: &[String], ordered: bool) -> Option<String> {
    if ordered {
        if expected.len() != actual.len() || expected != actual {
            let index = expected
                .iter()
                .zip(actual)
                .position(|(e, a)| e != a)
                .unwrap_or(expected.len().min(actual.len()));
            let at = |rows: &[String]| rows.get(index).cloned().unwrap_or("(no row)".to_string());
            return Some(format!(
                "first difference at row {index}\n  expected: {}\n  actual:   {}",
                at(expected),
                at(actual)
            ));
        }
        return None;
    }
    let missing = multiset_minus(expected, actual);
    let unexpected = multiset_minus(actual, expected);
    if missing.is_empty() && unexpected.is_empty() {
        return None;
    }
    let mut out = String::new();
    for row in &missing {
        out.push_str(&format!("  expected, not produced: {row}\n"));
    }
    for row in &unexpected {
        out.push_str(&format!("  produced, not expected: {row}\n"));
    }
    Some(out.trim_end().to_string())
}

/// The rows of `a` left after taking away one match in `b` for each.
fn multiset_minus(a: &[String], b: &[String]) -> Vec<String> {
    let mut left = b.to_vec();
    a.iter()
        .filter(|row| match left.iter().position(|r| r == *row) {
            Some(i) => {
                left.swap_remove(i);
                false
            }
            None => true,
        })
        .cloned()
        .collect()
}

/// The text of each test: a line, and the detail under a failure.
pub fn lines(outcomes: &[Outcome]) -> Vec<String> {
    let line = |o: &Outcome| {
        let mark = if o.passed() { '✓' } else { '✗' };
        let mut text = format!("{mark} unit  {}  ({})", o.name, o.model);
        for detail in o.failure.iter().flat_map(|f| f.lines()) {
            text.push_str(&format!("\n    {detail}"));
        }
        text
    };
    outcomes.iter().map(line).collect()
}
