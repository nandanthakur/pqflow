//! The keys of one connector in `pqflow.toml`. The errors never quote a value, as any of them
//! may be a password.

use anyhow::{anyhow, bail, Result};
use serde::de::DeserializeOwned;
use std::fmt;

/// What `pqflow.toml` sets for one connector, with `${NAME}` replaced in the keys that allow it.
pub struct Settings {
    /// Such as `a feed source`, for errors.
    what: String,
    /// Without `type`.
    table: toml::Table,
}

impl Settings {
    /// `what` names the owner of the settings in errors, as `a feed source` does.
    pub(crate) fn new(what: String, mut table: toml::Table) -> Self {
        table.remove("type");
        Self { what, table }
    }

    /// For the tests of a connector: the settings in `text`, as `pqflow.toml` has them in the
    /// table of one source or `publish`. `what` names their owner in errors, as `a feed source`
    /// does. A `${NAME}` stays as it is.
    pub fn from_toml(what: &str, text: &str) -> Result<Self> {
        // The error of the parser shows the line, which may have a password.
        let table = text.parse();
        let table = table.map_err(|_| anyhow!("the settings of {what} are not valid TOML"))?;
        Ok(Self::new(what.to_string(), table))
    }

    /// The keys that are set, without `type`.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.table.keys().map(String::as_str)
    }

    /// Fails when a key is set that is not in `known`: a typing mistake must not go unseen.
    pub fn only(&self, known: &[&str]) -> Result<()> {
        let Some(key) = self.keys().find(|key| !known.contains(key)) else {
            return Ok(());
        };
        let mut takes = vec!["type"];
        takes.extend(known);
        let last = takes.pop().unwrap_or_default();
        let takes = match takes.is_empty() {
            true => last.to_string(),
            false => format!("{} and {last}", takes.join(", ")),
        };
        bail!(
            "\"{key}\" does not apply to {}; it takes only {takes}",
            self.what
        )
    }

    /// The text of a key that must be set.
    pub fn text(&self, key: &str) -> Result<&str> {
        self.optional_text(key)?
            .ok_or_else(|| anyhow!("{} needs a {key}", self.what))
    }

    pub fn optional_text(&self, key: &str) -> Result<Option<&str>> {
        match self.table.get(key) {
            None => Ok(None),
            Some(toml::Value::String(text)) => Ok(Some(text)),
            Some(other) => bail!("{key} must be a string, got {}", other.type_str()),
        }
    }

    /// The value of a key that is not a string: a number, a list, a table or a type of your own.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let Some(value) = self.table.get(key) else {
            return Ok(None);
        };
        // The error of `toml` quotes the value.
        let read = value.clone().try_into();
        read.map(Some)
            .map_err(|_| anyhow!("{key} is not what {} takes there", self.what))
    }

    /// The settings in `table`, of the same owner.
    pub(crate) fn with(&self, table: toml::Table) -> Self {
        Self::new(self.what.clone(), table)
    }

    /// All the keys, for the settings that connectors and files share.
    pub(crate) fn table(&self) -> &toml::Table {
        &self.table
    }

    /// The value as TOML, for the connectors whose errors say what is wrong with it.
    pub(crate) fn value(&self, key: &str) -> Option<&toml::Value> {
        self.table.get(key)
    }
}

/// Shows the keys only.
impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.keys()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(text: &str) -> Settings {
        Settings::new("a feed source".to_string(), text.parse().unwrap())
    }

    #[test]
    fn reads_what_is_set() {
        let s = settings("type = \"feed\"\nurl = \"u\"\npages = 3\ncolumns = [\"a\", \"b\"]");
        assert_eq!(s.keys().collect::<Vec<_>>(), ["columns", "pages", "url"]);
        assert_eq!(s.text("url").unwrap(), "u");
        assert_eq!(s.optional_text("token").unwrap(), None);
        assert_eq!(s.get::<u32>("pages").unwrap(), Some(3));
        assert_eq!(
            s.get::<Vec<String>>("columns").unwrap().unwrap(),
            ["a", "b"]
        );
        assert!(s.only(&["url", "pages", "columns"]).is_ok());
    }

    #[test]
    fn errors_name_the_key_and_never_the_value() {
        let s = settings("url = \"hunter2\"\npages = \"hunter2\"\ntoken = 5");
        let errors = [
            (s.text("nope").unwrap_err(), "a feed source needs a nope"),
            (
                s.text("token").unwrap_err(),
                "token must be a string, got integer",
            ),
            (
                s.get::<u32>("pages").unwrap_err(),
                "pages is not what a feed source takes there",
            ),
            (
                s.only(&["url", "token"]).unwrap_err(),
                "\"pages\" does not apply to a feed source; it takes only type, url and token",
            ),
        ];
        for (error, expected) in errors {
            assert_eq!(format!("{error:#}"), expected);
        }
        assert!(!format!("{s:?}").contains("hunter2"));
    }
}
