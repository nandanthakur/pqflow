//! Model variables: `[vars]` defaults in pqflow.toml, `--vars key=value`, and
//! `$key` placeholders in model SQL. Values are bound as DataFusion named
//! parameters, never spliced into SQL text.

use crate::dag::{Dag, Model};
use anyhow::{bail, Context, Result};
use datafusion::common::ParamValues;
use datafusion::prelude::DataFrame;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{Expr, Value as SqlValue, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::ControlFlow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Str,
    Int,
    Float,
    Bool,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Str => "string",
            Kind::Int => "int",
            Kind::Float => "float",
            Kind::Bool => "bool",
        }
    }
}

/// A variable's value: its type and its canonical text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    kind: Kind,
    text: String,
}

/// Variable name -> value.
pub type Values = BTreeMap<String, Value>;

impl Value {
    fn string(text: &str) -> Self {
        Self {
            kind: Kind::Str,
            text: text.to_string(),
        }
    }

    /// `type=text`, so the integer 1 and the string "1" differ.
    pub fn canonical(&self) -> String {
        format!("{}={}", self.kind.name(), self.text)
    }

    pub fn scalar(&self) -> ScalarValue {
        // The text was parsed when the value was made.
        match self.kind {
            Kind::Str => ScalarValue::Utf8(Some(self.text.clone())),
            Kind::Int => ScalarValue::Int64(self.text.parse().ok()),
            Kind::Float => ScalarValue::Float64(self.text.parse().ok()),
            Kind::Bool => ScalarValue::Boolean(self.text.parse().ok()),
        }
    }

    /// The value as JSON, typed as written.
    pub fn json(&self) -> serde_json::Value {
        match self.kind {
            Kind::Str => serde_json::Value::String(self.text.clone()),
            Kind::Int => self
                .text
                .parse::<i64>()
                .map_or(serde_json::Value::Null, Into::into),
            Kind::Float => self
                .text
                .parse::<f64>()
                .map_or(serde_json::Value::Null, Into::into),
            Kind::Bool => self
                .text
                .parse::<bool>()
                .map_or(serde_json::Value::Null, Into::into),
        }
    }

    /// Parse `text` as the same type as `self` (the key's default).
    fn parse_like(&self, key: &str, text: &str) -> Result<Self> {
        let bad =
            |what: &str| format!("--vars {key}: '{text}' is not {what}, the type of its default");
        Ok(match self.kind {
            Kind::Str => Self::string(text),
            Kind::Int => Self {
                kind: Kind::Int,
                text: text
                    .parse::<i64>()
                    .with_context(|| bad("an integer"))?
                    .to_string(),
            },
            Kind::Float => Self {
                kind: Kind::Float,
                text: text
                    .parse::<f64>()
                    .with_context(|| bad("a float"))?
                    .to_string(),
            },
            Kind::Bool => Self {
                kind: Kind::Bool,
                text: text
                    .parse::<bool>()
                    .with_context(|| bad("true or false"))?
                    .to_string(),
            },
        })
    }
}

fn is_identifier(key: &str) -> bool {
    let mut chars = key.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The `[vars]` table as values.
pub fn from_config(table: &BTreeMap<String, toml::Value>) -> Result<Values> {
    let mut values = Values::new();
    for (key, raw) in table {
        if !is_identifier(key) {
            bail!("[vars] key '{key}' is not an identifier: use letters, digits and '_', not starting with a digit");
        }
        let value = match raw {
            toml::Value::String(s) => Value::string(s),
            toml::Value::Integer(i) => Value {
                kind: Kind::Int,
                text: i.to_string(),
            },
            toml::Value::Float(f) => Value {
                kind: Kind::Float,
                text: f.to_string(),
            },
            toml::Value::Boolean(b) => Value {
                kind: Kind::Bool,
                text: b.to_string(),
            },
            toml::Value::Datetime(_) => {
                bail!("[vars] {key} is a TOML date or time; put it in quotes to use it as text")
            }
            toml::Value::Array(_) | toml::Value::Table(_) => {
                bail!("[vars] {key} must be a string, integer, float or boolean")
            }
        };
        values.insert(key.clone(), value);
    }
    Ok(values)
}

/// Split `--vars` arguments at the first `=`. Each key is an identifier and
/// given once.
fn split_cli(args: &[String]) -> Result<Vec<(&str, &str)>> {
    let mut seen = BTreeSet::new();
    let mut pairs = Vec::new();
    for arg in args {
        let Some((key, text)) = arg.split_once('=') else {
            bail!("--vars '{arg}' is not key=value");
        };
        if !is_identifier(key) {
            bail!("--vars '{arg}': '{key}' is not an identifier (letters, digits and '_', not starting with a digit)");
        }
        if !seen.insert(key) {
            bail!("--vars key '{key}' was given more than once");
        }
        pairs.push((key, text));
    }
    Ok(pairs)
}

/// The defaults with the `--vars` values on top, each typed by its default.
pub fn resolve(defaults: &Values, args: &[String]) -> Result<Values> {
    let mut values = defaults.clone();
    for (key, text) in split_cli(args)? {
        let value = match defaults.get(key) {
            Some(default) => default.parse_like(key, text)?,
            None => Value::string(text),
        };
        values.insert(key.to_string(), value);
    }
    Ok(values)
}

#[derive(Default)]
struct Placeholders {
    named: BTreeSet<String>,
    positional: Option<String>,
}

impl Visitor for Placeholders {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Value(v) = expr {
            if let SqlValue::Placeholder(text) = &v.value {
                match text.strip_prefix('$') {
                    Some(name) if is_identifier(name) => {
                        self.named.insert(name.to_string());
                    }
                    Some(_) => self.positional = self.positional.take().or(Some(text.clone())),
                    None => {}
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// The variables a SQL text uses, sorted. Found in the parsed SQL, so a `$`
/// in a string or a comment is not one. A positional `$1` is an error.
pub fn placeholders(sql: &str) -> Result<Vec<String>> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    let mut found = Placeholders::default();
    let _ = statements.visit(&mut found);
    if let Some(text) = found.positional {
        bail!("positional placeholders are not supported: found {text}; use a named variable such as $name");
    }
    Ok(found.named.into_iter().collect())
}

fn missing(model: &str, key: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "model '{model}' uses variable ${key}, which has no default and no --vars value"
    )
}

/// Fail if `model`, or a view it reads (transitively), uses a variable with no value.
pub fn check(dag: &Dag, model: &Model) -> Result<()> {
    let mut seen = BTreeSet::new();
    let mut todo = vec![model];
    while let Some(next) = todo.pop() {
        if let Some(key) = next.variables.iter().find(|k| !next.vars.contains_key(*k)) {
            return Err(missing(&next.name, key));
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
    for key in placeholders(sql).context("in the query")? {
        let Some(value) = values.get(&key) else {
            bail!("the query uses variable ${key}, which has no default and no --vars value");
        };
        params.insert(key, value.scalar());
    }
    Ok(ParamValues::from(params))
}

/// Run an ad-hoc query's variables through `query_params` and bind them.
pub async fn plan_query(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
    values: &Values,
) -> Result<DataFrame> {
    let params = query_params(sql, values)?;
    ctx.sql(sql)
        .await?
        .with_param_values(params)
        .context("binding the variables of the query")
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

/// Print the unused-key warning for each key, once.
pub fn warn_unused(args: &[String], dag: &Dag, query: Option<&str>) {
    for key in unused_keys(args, dag, query) {
        eprintln!("warning: --vars key '{key}' is not used by any model");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Values {
        let mut table = BTreeMap::new();
        table.insert("n".to_string(), toml::Value::Integer(3));
        table.insert("f".to_string(), toml::Value::Float(1.5));
        table.insert("b".to_string(), toml::Value::Boolean(false));
        table.insert("s".to_string(), toml::Value::String("US".into()));
        from_config(&table).unwrap()
    }

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn types_a_cli_value_by_its_default() {
        let v = resolve(
            &defaults(),
            &args(&["n=7", "f=2", "b=true", "s=a=b", "x=1"]),
        )
        .unwrap();
        assert_eq!(v["n"].scalar(), ScalarValue::Int64(Some(7)));
        assert_eq!(v["f"].scalar(), ScalarValue::Float64(Some(2.0)));
        assert_eq!(v["b"].scalar(), ScalarValue::Boolean(Some(true)));
        assert_eq!(v["s"].scalar(), ScalarValue::Utf8(Some("a=b".into())));
        assert_eq!(v["x"].scalar(), ScalarValue::Utf8(Some("1".into())));
    }

    #[test]
    fn an_empty_value_is_the_empty_string() {
        let v = resolve(&defaults(), &args(&["s="])).unwrap();
        assert_eq!(v["s"].scalar(), ScalarValue::Utf8(Some(String::new())));
    }

    #[test]
    fn a_value_that_does_not_parse_names_the_key() {
        let e = resolve(&defaults(), &args(&["n=abc"])).unwrap_err();
        assert!(format!("{e:#}").contains("--vars n"), "{e:#}");
    }

    #[test]
    fn rejects_bad_keys_and_repeats() {
        for bad in [&["=1"][..], &["novalue"], &["1a=1"], &["a b=1"]] {
            assert!(resolve(&Values::new(), &args(bad)).is_err(), "{bad:?}");
        }
        let e = resolve(&Values::new(), &args(&["a=1", "a=2"])).unwrap_err();
        assert!(e.to_string().contains("'a'"));
    }

    #[test]
    fn config_rejects_dates_and_arrays() {
        let mut table = BTreeMap::new();
        table.insert(
            "start".to_string(),
            toml::Value::Datetime("2026-01-01".parse().unwrap()),
        );
        let e = from_config(&table).unwrap_err().to_string();
        assert!(e.contains("start") && e.contains("quotes"), "{e}");
        let mut table = BTreeMap::new();
        table.insert("xs".to_string(), toml::Value::Array(vec![]));
        assert!(from_config(&table).unwrap_err().to_string().contains("xs"));
    }

    #[test]
    fn finds_placeholders_in_the_ast_only() {
        let sql = "SELECT '$no' AS a, $b FROM t -- $c\nWHERE x = $a LIMIT $n";
        assert_eq!(placeholders(sql).unwrap(), ["a", "b", "n"]);
    }

    #[test]
    fn rejects_positional_placeholders() {
        let e = placeholders("SELECT $1").unwrap_err().to_string();
        assert!(
            e.contains("positional placeholders are not supported"),
            "{e}"
        );
    }

    #[test]
    fn canonical_text_keeps_the_type() {
        let v = resolve(&defaults(), &args(&["x=1"])).unwrap();
        assert_ne!(v["x"].canonical(), v["n"].canonical());
        assert_eq!(v["x"].canonical(), "string=1");
    }
}
