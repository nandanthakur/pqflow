//! What checks a project: `[tests]` and `[unit_tests]`, and `[metrics]`.

use crate::util::column_types::expected_type;
use crate::util::sql::{quote_ident, quote_literal};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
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
    /// In place of the others, the names of two metrics: this one is their ratio.
    pub numerator: Option<String>,
    pub denominator: Option<String>,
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

/// A check of a table. All but `Columns` compile to a query that must return no rows.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Check {
    NotNull,
    Unique,
    /// Compared as text, so numeric columns take values like `["1", "2"]`.
    AcceptedValues(#[serde(deserialize_with = "texts")] Vec<String>),
    /// Every non-NULL value must exist in `column` of the model or source `table`.
    Relationships {
        table: String,
        column: String,
    },
    /// Every non-NULL value must be neither below `min` nor above `max`.
    Range {
        min: Option<Bound>,
        max: Option<Bound>,
    },
    /// Every non-NULL value, as text, must match this regular expression.
    Pattern(String),
    /// The newest value must have at least this share of the rows that one before it usually has.
    NewestRows {
        at_least: Bound,
    },
    /// `[tests.<table>.columns]`: exactly these columns, each with the name of its type as
    /// `expected_type` gives it.
    #[serde(skip)]
    Columns(BTreeMap<String, String>),
}

impl Check {
    /// Its name, as it is written in `[tests]`.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::NotNull => "not_null",
            Self::Unique => "unique",
            Self::AcceptedValues(_) => "accepted_values",
            Self::Relationships { .. } => "relationships",
            Self::Range { .. } => "range",
            Self::Pattern(_) => "pattern",
            Self::NewestRows { .. } => "newest_rows",
            Self::Columns(_) => "columns",
        }
    }

    /// The SQL condition of a row that fails the check of `column`. `None` for a check that
    /// can't tell from the row alone.
    pub(crate) fn bad_row(&self, column: &str) -> Option<String> {
        let c = quote_ident(column);
        Some(match self {
            Self::NotNull => format!("{c} IS NULL"),
            Self::AcceptedValues(values) => {
                let list: Vec<String> = values.iter().map(|v| quote_literal(v)).collect();
                let list = list.join(", ");
                format!("{c} IS NOT NULL AND CAST({c} AS VARCHAR) NOT IN ({list})")
            }
            Self::Range { min, max } => {
                let outside = |sign: &str, bound: &Option<Bound>| {
                    Some(format!("{c} {sign} {}", bound.as_ref()?.literal()))
                };
                let outside = [outside("<", min), outside(">", max)];
                let outside: Vec<_> = outside.into_iter().flatten().collect();
                outside.join(" OR ")
            }
            Self::Pattern(pattern) => {
                format!("CAST({c} AS VARCHAR) !~ {}", quote_literal(pattern))
            }
            Self::Unique
            | Self::Relationships { .. }
            | Self::NewestRows { .. }
            | Self::Columns(_) => return None,
        })
    }
}

/// A list of texts, whole numbers and booleans, each as the text that SQL gives it.
fn texts<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    let values = Vec::<toml::Value>::deserialize(d)?.into_iter();
    let text = |value| match value {
        toml::Value::String(text) => Ok(text),
        toml::Value::Integer(number) => Ok(number.to_string()),
        toml::Value::Boolean(is_true) => Ok(is_true.to_string()),
        other => Err(D::Error::custom(format!(
            "{other} is not a text, a whole number or a boolean; put it in quotes"
        ))),
    };
    values.map(text).collect()
}

/// One end of a range.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Bound {
    Integer(i64),
    /// Finite, as `Eq` needs.
    Float(f64),
    /// Text, a date or a time.
    Text(String),
}

impl Eq for Bound {}

impl Bound {
    pub(crate) fn literal(&self) -> String {
        match self {
            Self::Integer(n) => n.to_string(),
            // With its point or exponent, so that SQL reads a float too.
            Self::Float(n) => format!("{n:?}"),
            Self::Text(text) => quote_literal(text),
        }
    }
}

impl<'de> Deserialize<'de> for Bound {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match toml::Value::deserialize(d)? {
            toml::Value::Integer(n) => Ok(Self::Integer(n)),
            toml::Value::Float(n) if n.is_finite() => Ok(Self::Float(n)),
            toml::Value::String(text) => Ok(Self::Text(text)),
            toml::Value::Datetime(time) => Ok(Self::Text(time.to_string())),
            other => Err(D::Error::custom(format!(
                "{other} is not a number, a date or a text"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Severity {
    #[default]
    Error,
    /// A failing check is reported but doesn't fail `pqflow test`.
    Warn,
    /// A run leaves the rows that fail the check out of the output (`project/quarantine`).
    /// Those in the output are an error.
    Quarantine,
}

/// table -> column -> checks.
pub type Tests = BTreeMap<String, BTreeMap<String, Vec<TestCheck>>>;

/// One entry of a column's check list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestCheck {
    pub check: Check,
    pub severity: Severity,
}

/// The key of a table's expected columns.
const COLUMNS: &str = "columns";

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
                    let entries = match value {
                        toml::Value::Array(entries) => entries,
                        // A column that is called so has a list.
                        toml::Value::Table(types) if column == COLUMNS => {
                            let check = expected_columns(types)
                                .map_err(|e| D::Error::custom(format!("{table}.{COLUMNS}: {e}")))?;
                            let severity = Severity::Error;
                            return Ok((column, vec![TestCheck { check, severity }]));
                        }
                        value => {
                            return Err(D::Error::custom(format!(
                                "{table}.{column}: expected a list of checks, got {value}"
                            )))
                        }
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

fn expected_columns(types: toml::Table) -> Result<Check, String> {
    if types.is_empty() {
        return Err("names no column".to_string());
    }
    let types = types.into_iter().map(|(column, value)| {
        let toml::Value::String(text) = &value else {
            return Err(format!(
                "column \"{column}\" must have a type in quotes, got {value}"
            ));
        };
        let name = expected_type(text).map_err(|e| format!("column \"{column}\": {e}"))?;
        Ok((column, name))
    });
    Ok(Check::Columns(types.collect::<Result<_, _>>()?))
}

/// What is wrong with a range, which would fail or pass for every row.
fn range_mistake(min: &Option<Bound>, max: &Option<Bound>) -> Option<&'static str> {
    let number = |bound: &Bound| match bound {
        Bound::Integer(n) => Some(*n as f64),
        Bound::Float(n) => Some(*n),
        Bound::Text(_) => None,
    };
    let (min, max) = match (min, max) {
        (None, None) => return Some("needs `min`, `max` or both"),
        (Some(min), Some(max)) => (number(min), number(max)),
        _ => return None,
    };
    match (min, max) {
        (Some(min), Some(max)) if min > max => Some("`min` is above `max`"),
        (Some(_), None) | (None, Some(_)) => Some("`min` and `max` must be of one kind"),
        _ => None,
    }
}

fn parse_check(value: toml::Value) -> Result<Check, String> {
    let shown = value.to_string();
    let check = value
        .try_into::<Check>()
        .map_err(|e| format!("invalid check {shown}: {}", e.message()))?;
    let mistake = match &check {
        Check::Range { min, max } => range_mistake(min, max),
        Check::NewestRows { at_least } => match at_least {
            Bound::Integer(1..) => None,
            Bound::Float(share) if *share > 0.0 => None,
            _ => Some("`at_least` must be a number above 0, such as 0.5 for half"),
        },
        _ => None,
    };
    if let Some(mistake) = mistake {
        return Err(format!("invalid check {shown}: {mistake}"));
    }
    Ok(check)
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
        Some(toml::Value::String(s)) if s == "quarantine" => Severity::Quarantine,
        Some(other) => {
            return Err(format!(
                "unknown severity {other}; expected \"error\", \"warn\" or \"quarantine\""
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
