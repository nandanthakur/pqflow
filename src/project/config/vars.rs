//! `[vars]` defaults and `--vars key=value`: typed values for `$key` in SQL.

use crate::util::sql::is_identifier;
use anyhow::{bail, Context, Result};
use datafusion::scalar::ScalarValue;
use std::collections::{BTreeMap, BTreeSet};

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

/// What comes before the name of a key among variables: no variable has such a name.
const KEY: &str = "[keys] ";

/// The name that the mark of a key has among variables.
pub(crate) fn key_entry(key: &str) -> String {
    format!("{KEY}{key}")
}

/// The name of the key that `entry` is the mark of; `None` for a variable.
pub(crate) fn key_of_entry(entry: &str) -> Option<&str> {
    entry.strip_prefix(KEY)
}

/// A variable, or a key among them, as a message names it.
pub(crate) fn in_words(entry: &str) -> String {
    match key_of_entry(entry) {
        Some(key) => format!("key '{key}'"),
        None => format!("variable '{entry}'"),
    }
}

impl Value {
    pub(crate) fn string(text: &str) -> Self {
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
    fn canonical_text_keeps_the_type() {
        let v = resolve(&defaults(), &args(&["x=1"])).unwrap();
        assert_ne!(v["x"].canonical(), v["n"].canonical());
        assert_eq!(v["x"].canonical(), "string=1");
    }
}
