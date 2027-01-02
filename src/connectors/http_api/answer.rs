//! JSON as a server wrote it: values are looked up in the text and stay text, so that a number
//! keeps all its digits and an object the order of its fields, in every build.

use anyhow::{bail, Result};
use serde_json::value::RawValue;
use std::collections::HashMap;

/// A JSON pointer (RFC 6901), such as `/meta/next`: the names on the way to a value.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Pointer {
    text: String,
    names: Vec<String>,
}

impl Pointer {
    /// `key` is the setting that has it.
    pub(super) fn parse(key: &str, text: &str) -> Result<Self> {
        let Some(names) = text.strip_prefix('/') else {
            bail!("{key} must be a JSON pointer, such as \"/data\" or \"/meta/next\"");
        };
        let names = names.split('/');
        Ok(Self {
            text: text.to_string(),
            names: names
                .map(|name| name.replace("~1", "/").replace("~0", "~"))
                .collect(),
        })
    }

    /// The field with this name, whatever characters it has.
    pub(super) fn field(name: &str) -> Self {
        Self {
            text: name.to_string(),
            names: vec![name.to_string()],
        }
    }

    /// As it is in the settings, for errors.
    pub(super) fn text(&self) -> &str {
        &self.text
    }

    pub(super) fn names(&self) -> &[String] {
        &self.names
    }

    /// The first name, and the ones after it.
    pub(super) fn split(&self) -> (&str, &[String]) {
        match self.names.split_first() {
            Some((first, rest)) => (first, rest),
            None => ("", &[]),
        }
    }

    pub(super) fn find<'a>(&self, value: &'a RawValue) -> Option<&'a RawValue> {
        find(value, &self.names)
    }
}

/// The value that `names` lead to, if it is there and not null.
pub(super) fn find<'a>(value: &'a RawValue, names: &[String]) -> Option<&'a RawValue> {
    let mut value = value;
    for name in names {
        value = match value.get().as_bytes().first()? {
            b'{' => fields(value)?.get(name).copied()?,
            b'[' => items(value)?.get(name.parse::<usize>().ok()?).copied()?,
            _ => return None,
        };
    }
    (value.get() != "null").then_some(value)
}

/// The fields of an object; `None` if it isn't one.
pub(super) fn fields(value: &RawValue) -> Option<HashMap<String, &RawValue>> {
    serde_json::from_str(value.get()).ok()
}

/// The items of a list; `None` if it isn't one.
pub(super) fn items(value: &RawValue) -> Option<Vec<&RawValue>> {
    match value.get().starts_with('[') {
        true => serde_json::from_str(value.get()).ok(),
        false => None,
    }
}

/// What a text says; `None` if it isn't one.
pub(super) fn text(value: &RawValue) -> Option<String> {
    serde_json::from_str(value.get()).ok()
}

pub(super) fn is_number(value: &RawValue) -> bool {
    value
        .get()
        .starts_with(|c: char| c == '-' || c.is_ascii_digit())
}

/// What an error calls a value, which it doesn't show.
pub(super) fn kind(value: &RawValue) -> &'static str {
    match value.get().as_bytes().first() {
        Some(b'"') => "a text",
        Some(b'{') => "an object",
        Some(b'[') => "a list",
        Some(b't' | b'f') => "a boolean",
        Some(b'n') | None => "a null",
        Some(_) => "a number",
    }
}

/// `value` on one line, without the spaces between its parts.
pub(super) fn compact(value: &RawValue) -> String {
    let mut compact = String::with_capacity(value.get().len());
    let (mut in_text, mut is_escaped) = (false, false);
    for c in value.get().chars() {
        if in_text {
            in_text = is_escaped || c != '"';
            is_escaped = c == '\\' && !is_escaped;
        } else if c.is_ascii_whitespace() {
            continue;
        } else {
            in_text = c == '"';
        }
        compact.push(c);
    }
    compact
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(text: &str) -> Box<RawValue> {
        RawValue::from_string(text.to_string()).unwrap()
    }

    #[test]
    fn a_pointer_finds_what_is_there() {
        let value = raw(r#"{"a": {"b/c": [10, {"~": 12345678901234567890.10}]}, "n": null}"#);
        let find = |text| {
            let found = Pointer::parse("rows", text).unwrap().find(&value);
            found.map(|v| v.get().to_string())
        };
        assert_eq!(find("/a/b~1c/0").as_deref(), Some("10"));
        assert_eq!(
            find("/a/b~1c/1/~0").as_deref(),
            Some("12345678901234567890.10")
        );
        for missing in ["/n", "/n/x", "/x", "/a/b", "/a/b~1c/2", "/a/b~1c/x", "/"] {
            assert_eq!(find(missing), None, "{missing}");
        }
    }

    #[test]
    fn compact_leaves_texts_alone() {
        let value = raw("{ \"a b\" : \"x  \\\" y \\\\\" ,\n \"z\" : [ 1 , 2 ] }");
        let expected = "{\"a b\":\"x  \\\" y \\\\\",\"z\":[1,2]}";
        assert_eq!(compact(&value), expected);
    }
}
