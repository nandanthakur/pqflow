//! The `-- pqflow: key=value` header of a model file. The setting's type decides
//! how its text is read, so a new setting of a type listed here needs nothing
//! but its field in `ModelSettings`.
//!
//! What a header and `[models.<name>]` accept, and every message, is pinned in
//! `tests/it/model_settings.rs`.

use super::{
    ClusterRule, Materialized, ModelSettings, OnSchemaChange, OnVarsChange, RawLimit, RawPublish,
    RawQuota, RawRows, RawText, RefreshTier, Replace,
};
use anyhow::{bail, Context, Result};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::BTreeMap;

const PREFIX: &str = "pqflow:";

/// The one setting a header can't hold: its connection belongs in `pqflow.toml`.
const CONFIG_ONLY: &str = "publish";

/// The one list that doesn't hold columns.
const TAGS: &str = "tags";

/// What only says something about the model, and nothing about its output.
const NOTES: [&str; 3] = [TAGS, "description", "owner"];

/// Every key the header accepts.
pub fn header_keys() -> Vec<&'static str> {
    ModelSettings::NAMES
        .iter()
        .copied()
        .filter(|name| *name != CONFIG_ONLY)
        .collect()
}

/// `a, b, c or d`
pub(super) fn one_of(names: &[&str]) -> String {
    match names.split_last() {
        Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
        None => String::new(),
    }
}

/// The `key` and `value` of each `-- pqflow:` line in the comment block at the
/// top of a SQL file, which ends at the first line that is not blank or a `--`
/// comment.
pub(crate) fn header_lines(sql: &str) -> impl Iterator<Item = Result<(&str, &str)>> {
    sql.lines()
        .map(str::trim)
        .take_while(|line| line.is_empty() || line.starts_with("--"))
        .filter_map(|line| {
            let setting = line.strip_prefix("--")?.trim().strip_prefix(PREFIX)?;
            Some(
                setting
                    .split_once('=')
                    .map(|(key, value)| (key.trim(), value.trim()))
                    .with_context(|| format!("header line '{line}' is not key=value")),
            )
        })
}

/// Where the comment block at the top of `sql` ends.
pub(super) fn after_header(sql: &str) -> usize {
    let in_header = |line: &&str| {
        let line = line.trim();
        line.is_empty() || line.starts_with("--")
    };
    let lines = sql.split_inclusive('\n').take_while(in_header);
    lines.map(str::len).sum()
}

/// `sql` without the header lines of `NOTES`: the text that decides the output.
pub(crate) fn without_notes(sql: &str) -> Cow<'_, str> {
    let is_note = |line: &str| {
        let key = header_lines(line).next().and_then(Result::ok);
        key.is_some_and(|(key, _)| NOTES.contains(&key))
    };
    let (header, rest) = sql.split_at(after_header(sql));
    let lines = || header.split_inclusive('\n');
    if !lines().any(is_note) {
        return Cow::Borrowed(sql);
    }
    lines().filter(|l| !is_note(l)).chain([rest]).collect()
}

/// Read a model's `-- pqflow:` header.
pub fn parse_header(sql: &str) -> Result<ModelSettings> {
    let mut settings = ModelSettings::default();
    for line in header_lines(sql) {
        let (key, text) = line?;
        if !settings.set_from_header(key, text)? {
            bail!(
                "unknown setting '{key}' in header (expected {})",
                one_of(&header_keys())
            );
        }
    }
    Ok(settings)
}

/// A setting that can be read from the text after `key=`.
pub(crate) trait HeaderValue: Sized {
    fn read(key: &str, text: &str) -> Result<Self>;
}

/// `name` or `"name"`.
impl HeaderValue for String {
    fn read(_: &str, text: &str) -> Result<Self> {
        let value = if text.starts_with('"') {
            toml_value(text).with_context(|| format!("'{text}' is not a TOML string"))?
        } else {
            text.to_string()
        };
        if value.is_empty() {
            bail!("empty value");
        }
        Ok(value)
    }
}

impl HeaderValue for RawText {
    fn read(key: &str, text: &str) -> Result<Self> {
        Ok(Self::Text(String::read(key, text)?))
    }
}

impl HeaderValue for RawLimit {
    fn read(key: &str, text: &str) -> Result<Self> {
        Ok(Self::Text(String::read(key, text)?))
    }
}

/// `country`, `country,region`, `"country"` or `["country", "region"]`.
impl HeaderValue for Vec<String> {
    fn read(key: &str, text: &str) -> Result<Self> {
        let items = if text.starts_with('[') || text.starts_with('"') {
            let value = toml_value(text)
                .with_context(|| format!("'{text}' is not a TOML string or array"))?;
            match value {
                toml::Value::Array(items) => items,
                single => vec![single],
            }
            .into_iter()
            .map(|item| match item {
                toml::Value::String(s) => Ok(s),
                other => bail!("{key} entries must be strings, got {other}"),
            })
            .collect::<Result<Self>>()?
        } else {
            text.split(',').map(|s| s.trim().to_string()).collect()
        };
        if items.is_empty() || items.iter().any(String::is_empty) {
            let what = if key == TAGS { "tag" } else { "column name" };
            bail!("{key} '{text}' has an empty {what}");
        }
        Ok(items)
    }
}

impl HeaderValue for usize {
    fn read(key: &str, text: &str) -> Result<Self> {
        text.parse::<i64>()
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0)
            .with_context(|| format!("{key} must be a positive whole number, got '{text}'"))
    }
}

impl HeaderValue for u32 {
    fn read(key: &str, text: &str) -> Result<Self> {
        text.parse()
            .ok()
            .with_context(|| format!("{key} must be a whole number of 0 or more, got '{text}'"))
    }
}

impl HeaderValue for bool {
    fn read(key: &str, text: &str) -> Result<Self> {
        text.parse()
            .ok()
            .with_context(|| format!("{key} must be true or false, got '{text}'"))
    }
}

impl HeaderValue for RawRows {
    fn read(_: &str, text: &str) -> Result<Self> {
        Ok(text
            .parse()
            .map_or_else(|_| Self::Other(text.to_string()), Self::Whole))
    }
}

/// `100`, `5%` or `"5%"`.
impl HeaderValue for RawQuota {
    fn read(key: &str, text: &str) -> Result<Self> {
        match text.parse() {
            Ok(n) => Ok(Self::Whole(n)),
            Err(_) => Ok(Self::Text(String::read(key, text)?)),
        }
    }
}

/// `[{ within = "3 days", every = "run" }, ...]`, as in `pqflow.toml`.
impl HeaderValue for Vec<RefreshTier> {
    fn read(_: &str, text: &str) -> Result<Self> {
        toml_value(text).with_context(|| {
            format!("'{text}' is not a TOML array of {{ within = \"N days\", every = ... }} tables")
        })
    }
}

/// `{ order_id = "delta_binary_packed" }`, as in `pqflow.toml`.
impl HeaderValue for BTreeMap<String, RawText> {
    fn read(_: &str, text: &str) -> Result<Self> {
        toml_value(text)
            .with_context(|| format!("'{text}' is not a TOML table of column = \"encoding\""))
    }
}

impl HeaderValue for Materialized {
    fn read(key: &str, text: &str) -> Result<Self> {
        choice(
            key,
            text,
            &[
                ("table", Self::Table),
                ("incremental", Self::Incremental),
                ("view", Self::View),
            ],
        )
    }
}

impl HeaderValue for OnSchemaChange {
    fn read(key: &str, text: &str) -> Result<Self> {
        choice(
            key,
            text,
            &[
                ("fail", Self::Fail),
                ("append_new_columns", Self::AppendNewColumns),
                ("widen", Self::Widen),
            ],
        )
    }
}

impl HeaderValue for OnVarsChange {
    fn read(key: &str, text: &str) -> Result<Self> {
        choice(
            key,
            text,
            &[("rebuild", Self::Rebuild), ("append", Self::Append)],
        )
    }
}

impl HeaderValue for Replace {
    fn read(key: &str, text: &str) -> Result<Self> {
        choice(
            key,
            text,
            &[
                ("before_tests", Self::BeforeTests),
                ("after_tests", Self::AfterTests),
            ],
        )
    }
}

impl HeaderValue for ClusterRule {
    fn read(key: &str, text: &str) -> Result<Self> {
        choice(
            key,
            text,
            &[("always", Self::Always), ("never", Self::Never)],
        )
    }
}

impl HeaderValue for RawPublish {
    fn read(key: &str, _: &str) -> Result<Self> {
        bail!("{key} can be set only in pqflow.toml, under [models.<name>]")
    }
}

/// One of a few names, each with its value.
fn choice<T: Copy>(key: &str, text: &str, choices: &[(&str, T)]) -> Result<T> {
    let given = String::read(key, text)?;
    choices
        .iter()
        .find(|(name, _)| *name == given)
        .map(|(_, value)| *value)
        .with_context(|| {
            let names: Vec<&str> = choices.iter().map(|(name, _)| *name).collect();
            format!("{key} must be {}, got '{given}'", one_of(&names))
        })
}

/// Text written as a TOML value.
pub(super) fn toml_value<T: DeserializeOwned>(text: &str) -> Result<T> {
    #[derive(Deserialize)]
    struct Wrapper<T> {
        v: T,
    }
    let wrapper: Wrapper<T> = toml::from_str(&format!("v = {text}"))?;
    Ok(wrapper.v)
}
