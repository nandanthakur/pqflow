//! `${NAME}`, `${NAME:-default}` and `$$` in `pqflow.toml` values.
//!
//! The lookup is passed in, so tests don't touch the process environment.

use anyhow::{bail, Result};
use std::env::VarError;

/// Expands `text` in one left-to-right pass. `key` names the setting in errors.
/// A value taken from `lookup` is inserted as text and never scanned again.
pub fn expand(
    key: &str,
    text: &str,
    lookup: impl Fn(&str) -> Result<Option<String>, VarError>,
) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        if let Some(tail) = after.strip_prefix('$') {
            out.push('$');
            rest = tail;
        } else if let Some(body) = after.strip_prefix('{') {
            let Some(end) = body.find('}') else {
                bail!("{key} has an unclosed ${{ in ${{{body}");
            };
            let inner = &body[..end];
            let (name, default) = match inner.split_once(":-") {
                Some((name, default)) => (name, Some(default)),
                None => (inner, None),
            };
            if name.is_empty() {
                bail!("{key} has an empty variable name in ${{{inner}}}");
            }
            if !is_name(name) {
                bail!("{key} has an invalid variable name in ${{{inner}}}");
            }
            if default.is_some_and(|d| d.contains("${")) {
                bail!("{key} has a ${{ inside a default in ${{{inner}}}");
            }
            let value = match lookup(name) {
                Ok(value) => value,
                Err(VarError::NotPresent) => None,
                Err(VarError::NotUnicode(_)) => {
                    bail!("{key} uses ${{{name}}}, whose value is not valid Unicode")
                }
            };
            match (value, default) {
                (Some(v), Some(d)) => out.push_str(if v.is_empty() { d } else { &v }),
                (Some(v), None) => out.push_str(&v),
                (None, Some(d)) => out.push_str(d),
                (None, None) => bail!("{key} uses ${{{name}}}, which is not set"),
            }
            rest = &body[end + 1..];
        } else {
            out.push('$');
            rest = after;
        }
    }
    out.push_str(rest);
    Ok(out)
}

fn is_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}
