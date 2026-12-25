//! `pqflow test --select`: which tests belong to the selected models. The others are
//! taken out before anything runs, so nothing they read is opened.

use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::data_tests::SqlTest;
use crate::state::reads;
use std::collections::BTreeSet;

/// `cfg` and `sql_tests` with only the tests of the models `selected`:
/// - unit tests and column checks of a selected model;
/// - column checks and freshness of a source that a selected model reads, through
///   views too;
/// - SQL tests that read a selected model, through views too. One that can't be parsed
///   stays, as it may be one of them.
pub fn narrow(
    mut cfg: Config,
    sql_tests: Vec<SqlTest>,
    dag: &Dag,
    selected: &BTreeSet<String>,
) -> (Config, Vec<SqlTest>) {
    let models = selected.iter().filter_map(|name| dag.get(name));
    let sources: BTreeSet<&str> = models.flat_map(|m| reads(dag, m).sources).collect();
    cfg.unit_tests
        .retain(|_, test| test.model.as_ref().is_some_and(|m| selected.contains(m)));
    let known =
        |cfg: &Config, table: &str| dag.get(table).is_some() || cfg.sources.contains_key(table);
    let mut tests = std::mem::take(&mut cfg.tests);
    // Checks on a table that doesn't exist stay, for the error that names it.
    tests.retain(|table, _| {
        selected.contains(table) || sources.contains(table.as_str()) || !known(&cfg, table)
    });
    cfg.tests = tests;
    cfg.sources
        .retain_freshness(|source| sources.contains(source));
    let sql_tests = sql_tests
        .into_iter()
        .filter(|test| test.invalid.is_some() || reads_any(dag, &test.reads, selected))
        .collect();
    (cfg, sql_tests)
}

/// Whether `pqflow test` (with `unit`, `pqflow test --unit`) has nothing to run.
pub fn is_empty(cfg: &Config, sql_tests: &[SqlTest], unit: bool) -> bool {
    let fresh = || cfg.sources.files().any(|(_, f)| f.freshness.is_some());
    cfg.unit_tests.is_empty() && (unit || cfg.tests.is_empty() && sql_tests.is_empty() && !fresh())
}

/// Whether one of `tables` is a selected model or a view that reads one.
fn reads_any(dag: &Dag, tables: &BTreeSet<String>, selected: &BTreeSet<String>) -> bool {
    let models = models_read(dag, tables);
    models.iter().any(|m| selected.contains(&m.name))
}

/// The models that reading `tables` reads, in run order: those named and, for a view,
/// what is behind it.
pub(crate) fn models_read<'a>(dag: &'a Dag, tables: &BTreeSet<String>) -> Vec<&'a Model> {
    let mut seen = BTreeSet::new();
    let mut todo: Vec<&str> = tables.iter().map(String::as_str).collect();
    while let Some(table) = todo.pop() {
        if let Some(model) = dag.get(table).filter(|_| seen.insert(table.to_string())) {
            if !model.has_output() {
                todo.extend(model.deps.iter().map(String::as_str));
            }
        }
    }
    let models = dag.models().iter();
    models.filter(|m| seen.contains(&m.name)).collect()
}
