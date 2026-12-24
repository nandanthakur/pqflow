//! What checks a project: `[tests]` and `[unit_tests]`, and `[metrics]`.

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

/// One `[metrics.<name>]`. `table` and `expression` are `Option` so a missing
/// key reaches `metrics::validate`, whose error names the metric.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metric {
    /// A source or model.
    pub table: Option<String>,
    /// An aggregate such as `SUM(amount)`, inserted into the query as written.
    pub expression: Option<String>,
    /// Columns `--by` may group by.
    #[serde(default)]
    pub dimensions: Vec<String>,
}

/// One `[unit_tests.<name>]`. `model` and `expect` are `Option` so a missing key
/// reaches `unit_tests::validate`, whose error names the test.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitTest {
    pub model: Option<String>,
    /// Table name -> rows (column -> value) the model reads.
    #[serde(default)]
    pub given: BTreeMap<String, Vec<BTreeMap<String, toml::Value>>>,
    pub expect: Option<Vec<BTreeMap<String, toml::Value>>>,
    /// Compare rows in sequence instead of as a multiset.
    #[serde(default)]
    pub ordered: bool,
}

/// A column check. Each compiles to a query that must return no rows.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Check {
    NotNull,
    Unique,
    /// Compared as text, so numeric columns take values like `["1", "2"]`.
    AcceptedValues(Vec<String>),
    /// Every non-NULL value must exist in `column` of the model or source `table`.
    Relationships {
        table: String,
        column: String,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Severity {
    #[default]
    Error,
    /// A failing check is reported but doesn't fail `pqflow test`.
    Warn,
}

/// table -> column -> checks.
pub type Tests = BTreeMap<String, BTreeMap<String, Vec<TestCheck>>>;

/// One entry of a column's check list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestCheck {
    pub check: Check,
    pub severity: Severity,
}

pub(super) fn tests<'de, D: Deserializer<'de>>(d: D) -> Result<Tests, D::Error> {
    BTreeMap::<String, toml::Value>::deserialize(d)?
        .into_iter()
        .map(|(table, value)| {
            let toml::Value::Table(columns) = value else {
                return Err(D::Error::custom(format!(
                    "{table}: expected a table of columns, got {value}"
                )));
            };
            let columns = columns
                .into_iter()
                .map(|(column, value)| {
                    let toml::Value::Array(entries) = value else {
                        return Err(D::Error::custom(format!(
                            "{table}.{column}: expected a list of checks, got {value}"
                        )));
                    };
                    let parsed = entries
                        .into_iter()
                        .map(|v| parse_test_check(v).map_err(|e| format!("{table}.{column}: {e}")))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(D::Error::custom)?;
                    Ok((column, parsed))
                })
                .collect::<Result<_, D::Error>>()?;
            Ok((table, columns))
        })
        .collect()
}

fn parse_check(value: toml::Value) -> Result<Check, String> {
    let shown = value.to_string();
    value
        .try_into::<Check>()
        .map_err(|e| format!("invalid check {shown}: {}", e.message()))
}

fn parse_test_check(value: toml::Value) -> Result<TestCheck, String> {
    let mut table = match value {
        toml::Value::Table(t) if t.contains_key("check") || t.contains_key("severity") => t,
        other => {
            return Ok(TestCheck {
                check: parse_check(other)?,
                severity: Severity::Error,
            })
        }
    };
    let severity = match table.remove("severity") {
        None => Severity::Error,
        Some(toml::Value::String(s)) if s == "error" => Severity::Error,
        Some(toml::Value::String(s)) if s == "warn" => Severity::Warn,
        Some(other) => {
            return Err(format!(
                "unknown severity {other}; expected \"error\" or \"warn\""
            ))
        }
    };
    let Some(check) = table.remove("check") else {
        return Err("severity needs a `check`".to_string());
    };
    if let Some(key) = table.keys().next() {
        return Err(format!(
            "unknown key '{key}' next to `check` and `severity`"
        ));
    }
    Ok(TestCheck {
        check: parse_check(check)?,
        severity,
    })
}
