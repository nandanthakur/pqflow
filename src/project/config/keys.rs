//! `[keys]`: secrets that `hmac` in SQL uses by name.

use anyhow::{anyhow, bail, Result};
use std::collections::BTreeMap;
use std::env::VarError;
use std::fmt;

/// Key name -> where its value comes from, and the value.
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub struct Keys(BTreeMap<String, Key>);

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    /// The variable of the environment that has it.
    variable: String,
    /// `None` when that isn't set: only what uses the key needs it.
    value: Option<String>,
}

/// Only the names: this is part of what other types print.
impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Keys {
    /// Takes `[keys]` out of `config`. No error quotes a value, which may be a key that
    /// somebody wrote there.
    pub(super) fn take(
        config: &mut toml::Table,
        lookup: impl Fn(&str) -> Result<Option<String>, VarError>,
    ) -> Result<Self> {
        let keys = match config.remove("keys") {
            None => return Ok(Self::default()),
            Some(toml::Value::Table(keys)) => keys,
            Some(_) => bail!("keys must be a table, with a line such as pseudonyms = {SHAPE}"),
        };
        let read = |(name, written): (String, toml::Value)| {
            let Some(variable) = written.as_str().and_then(variable) else {
                bail!(
                    "[keys] {name} must name a variable of the environment, as in \
                     {name} = {SHAPE}; the key itself doesn't belong in pqflow.toml"
                );
            };
            let value = lookup(variable)
                .map_err(|_| anyhow!("[keys] {name}: ${{{variable}}} isn't valid Unicode"))?;
            if value.as_ref().is_some_and(String::is_empty) {
                bail!("[keys] {name}: ${{{variable}}} is empty");
            }
            let variable = variable.to_string();
            Ok((name, Key { variable, value }))
        };
        keys.into_iter().map(read).collect::<Result<_>>().map(Self)
    }

    /// The value of the key `name`, or why there is none.
    pub(crate) fn get(&self, name: &str) -> Result<&str, String> {
        let Some(key) = self.0.get(name) else {
            let names: Vec<&str> = self.0.keys().map(String::as_str).collect();
            return Err(match names.as_slice() {
                [] => format!("there is no key '{name}', as pqflow.toml has no [keys]"),
                names => format!(
                    "there is no key '{name}' in [keys], which has '{}'",
                    names.join("', '")
                ),
            });
        };
        let unset = || {
            format!(
                "key '{name}' has its value in ${{{}}}, which is not set",
                key.variable
            )
        };
        key.value.as_deref().ok_or_else(unset)
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }
}

const SHAPE: &str = "\"${PSEUDONYM_KEY}\"";

/// `NAME` of a text that is `${NAME}` and nothing else.
fn variable(text: &str) -> Option<&str> {
    let name = text.strip_prefix("${")?.strip_suffix('}')?;
    crate::util::sql::is_identifier(name).then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(toml: &str) -> Result<Keys> {
        let lookup = |name: &str| match name {
            "SET" => Ok(Some("hunter2".to_string())),
            "EMPTY" => Ok(Some(String::new())),
            _ => Ok(None),
        };
        Keys::take(&mut toml::from_str(toml).unwrap(), lookup)
    }

    #[test]
    fn a_key_comes_from_the_environment_and_is_not_printed() {
        let keys = keys("[keys]\na = \"${SET}\"\nb = \"${UNSET}\"").unwrap();
        assert_eq!(keys.get("a"), Ok("hunter2"));
        assert!(keys.get("b").unwrap_err().contains("${UNSET}"));
        assert!(keys.get("c").unwrap_err().contains("'a', 'b'"));
        assert_eq!(format!("{keys:?}"), "{\"a\", \"b\"}");
    }

    #[test]
    fn a_key_that_is_written_is_refused_and_not_quoted() {
        for value in [
            "\"hunter2\"",
            "\"${SET:-hunter2}\"",
            "\"${SET}hunter2\"",
            "[\"hunter2\"]",
        ] {
            let error = format!("{:#}", keys(&format!("keys.a = {value}")).unwrap_err());
            assert!(error.contains("[keys] a must name a variable"), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
        let error = keys("keys.a = \"${EMPTY}\"").unwrap_err().to_string();
        assert!(error.contains("${EMPTY} is empty"), "{error}");
        assert!(keys("keys = \"hunter2\"").is_err());
    }
}
