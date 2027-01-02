//! `paging`: how the next page of an answer is asked for, and how the last one is told.

use crate::connectors::http_api::answer::{fields, is_number, kind, text, Pointer};
use crate::connectors::http_api::Body;
use anyhow::{bail, Context, Result};
use reqwest::header::{HeaderMap, LINK};
use serde_json::value::{to_raw_value, RawValue};

const TYPES: &str = "link, next_url, cursor, last_row, offset or page";

#[derive(Debug, Clone)]
pub(super) enum Paging {
    /// The address in the `Link` header.
    Link,
    /// The address at a place in the answer.
    NextUrl { from: Pointer },
    /// The value at a place in the answer.
    Cursor { from: Pointer, sent: Parameter },
    /// The value at a place in the last row.
    LastRow {
        from: Pointer,
        more: Option<Pointer>,
        sent: Parameter,
    },
    /// The number of rows so far.
    Offset {
        more: Option<Pointer>,
        sent: Parameter,
    },
    /// The number of the page.
    Page {
        start: u64,
        more: Option<Pointer>,
        sent: Parameter,
    },
}

/// Where a value that pqflow sends goes.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Parameter {
    /// As it is in the settings.
    pub(super) name: String,
    /// Its place in the body; `None` if it goes into the query.
    pub(super) in_body: Option<Pointer>,
}

impl Parameter {
    /// `place` is the `in` of the setting `key`.
    pub(super) fn new(key: &str, name: &str, place: Option<&str>, is_post: bool) -> Result<Self> {
        let in_body = match place {
            Some(_) if !is_post => bail!("in only applies to method = \"post\""),
            Some("query") => false,
            None | Some("body") => is_post,
            Some(_) => bail!("in of {key} must be \"body\" or \"query\""),
        };
        Ok(Self {
            name: name.to_string(),
            in_body: match in_body {
                true if name.starts_with('/') => Some(Pointer::parse("parameter", name)?),
                true => Some(Pointer::field(name)),
                false => None,
            },
        })
    }

    /// An error if `body` has something on the way to the place that can't have fields.
    pub(super) fn check(&self, key: &str, body: Option<&Body>) -> Result<()> {
        let (Some(place), Some(body)) = (&self.in_body, body) else {
            return Ok(());
        };
        let (first, rest) = place.split();
        let Some(mut value) = body.get(first).map(AsRef::as_ref) else {
            return Ok(());
        };
        for name in rest {
            let Some(mut inner) = fields(value) else {
                bail!(
                    "parameter of {key} is \"{}\", but body has {} on the way there, not a table",
                    self.name,
                    kind(value)
                );
            };
            match inner.remove(name) {
                Some(next) => value = next,
                None => break,
            }
        }
        Ok(())
    }

    /// Whether one of them would replace the other.
    pub(super) fn overlaps(&self, other: &Self) -> bool {
        match (&self.in_body, &other.in_body) {
            (Some(one), Some(other)) => {
                let (one, other) = (one.names(), other.names());
                one.starts_with(other) || other.starts_with(one)
            }
            (None, None) => self.name == other.name,
            _ => false,
        }
    }
}

/// Puts `value` at the place that `names` lead to, and makes the objects that aren't there.
pub(super) fn put(fields: &mut Body, names: &[String], value: Box<RawValue>) -> Result<()> {
    let Some((first, rest)) = names.split_first() else {
        return Ok(());
    };
    let value = match rest {
        [] => value,
        rest => {
            let inner = fields.get(first);
            let inner = inner.map(|inner| serde_json::from_str::<Body>(inner.get()));
            let mut inner = inner.transpose()?.unwrap_or_default();
            put(&mut inner, rest, value)?;
            to_raw_value(&inner)?
        }
    };
    fields.insert(first.clone(), value);
    Ok(())
}

/// What asks for a page.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Next {
    /// An address, which can be relative to the one before it.
    Address(String),
    /// The value of the parameter, as JSON.
    Value(String),
}

/// One page, and what came before it.
pub(super) struct Page<'a> {
    pub(super) headers: &'a HeaderMap,
    pub(super) answer: &'a RawValue,
    pub(super) rows: &'a [&'a RawValue],
    /// This page included.
    pub(super) rows_so_far: u64,
    pub(super) pages_so_far: u64,
}

impl Paging {
    pub(super) fn parse(value: &toml::Value, is_post: bool) -> Result<Self> {
        let toml::Value::Table(table) = value else {
            bail!(
                "paging must be a table such as {{ type = \"link\" }}, got {}",
                value.type_str()
            );
        };
        let kind = match table.get("type").and_then(toml::Value::as_str) {
            Some(kind) if TYPES.split([',', ' ']).any(|t| t == kind && t != "or") => kind,
            _ => bail!("paging needs a type: {TYPES}"),
        };
        let known: &[&str] = match kind {
            "link" => &[],
            "next_url" => &["from"],
            "cursor" => &["from", "parameter", "in"],
            "last_row" => &["from", "parameter", "in", "more"],
            "offset" => &["parameter", "in", "more"],
            _ => &["parameter", "in", "more", "start"],
        };
        let mut keys = table.keys().filter(|key| *key != "type");
        if let Some(key) = keys.find(|key| !known.contains(&key.as_str())) {
            bail!("\"{key}\" does not apply to paging of type \"{kind}\"");
        }
        let of = |key: &str| match table.get(key) {
            None => Ok(None),
            Some(toml::Value::String(text)) => Ok(Some(text.as_str())),
            Some(other) => bail!("{key} of paging must be a string, got {}", other.type_str()),
        };
        let needed = |key: &str| {
            let missing = || format!("paging of type \"{kind}\" needs a {key}");
            of(key)?.with_context(missing)
        };
        let from = || Pointer::parse("from of paging", needed("from")?);
        let more = || {
            let more = of("more")?;
            more.map(|text| Pointer::parse("more of paging", text))
                .transpose()
        };
        let sent = || -> Result<Parameter> {
            Parameter::new("paging", needed("parameter")?, of("in")?, is_post)
        };
        Ok(match kind {
            "link" => Self::Link,
            "next_url" => Self::NextUrl { from: from()? },
            "cursor" => Self::Cursor {
                from: from()?,
                sent: sent()?,
            },
            "last_row" => Self::LastRow {
                from: from()?,
                more: more()?,
                sent: sent()?,
            },
            "offset" => Self::Offset {
                more: more()?,
                sent: sent()?,
            },
            _ => Self::Page {
                start: match table.get("start") {
                    None => 1,
                    Some(start) => {
                        let start = start.as_integer().and_then(|n| u64::try_from(n).ok());
                        start.context("start of paging must be a whole number, zero or more")?
                    }
                },
                more: more()?,
                sent: sent()?,
            },
        })
    }

    pub(super) fn parameter(&self) -> Option<&Parameter> {
        match self {
            Self::Link | Self::NextUrl { .. } => None,
            Self::Cursor { sent, .. }
            | Self::LastRow { sent, .. }
            | Self::Offset { sent, .. }
            | Self::Page { sent, .. } => Some(sent),
        }
    }

    /// What asks for the first page, where that isn't the plain address.
    pub(super) fn first(&self) -> Option<Next> {
        match self {
            Self::Offset { .. } => Some(Next::Value("0".to_string())),
            Self::Page { start, .. } => Some(Next::Value(start.to_string())),
            _ => None,
        }
    }

    /// What asks for the page after this one. `None` only when this one was the last.
    pub(super) fn next(&self, page: &Page<'_>) -> Result<Option<Next>> {
        match self {
            Self::Link => Ok(next_link(page.headers)?.map(Next::Address)),
            Self::NextUrl { from } => {
                let Some(found) = from.find(page.answer) else {
                    return Ok(None);
                };
                let address = text(found).with_context(|| {
                    format!("the next address, at {}, is {}", from.text(), kind(found))
                })?;
                Ok((!address.is_empty()).then_some(Next::Address(address)))
            }
            Self::Cursor { from, .. } => match from.find(page.answer) {
                None => Ok(None),
                Some(found) if found.get() == "\"\"" => Ok(None),
                Some(found) => value(found, from).map(Some),
            },
            Self::LastRow { from, more, .. } => {
                if !has_more(more.as_ref(), page)? {
                    return Ok(None);
                }
                let last = page.rows.last().context(CONTRADICTION)?;
                let found = from.find(last).with_context(|| {
                    let place = from.text();
                    format!("the last row has nothing at {place}, which asks for the next page")
                })?;
                value(found, from).map(Some)
            }
            Self::Offset { more, .. } => match has_more(more.as_ref(), page)? {
                // It would ask for the same rows for ever.
                true if page.rows.is_empty() => bail!(CONTRADICTION),
                true => Ok(Some(Next::Value(page.rows_so_far.to_string()))),
                false => Ok(None),
            },
            Self::Page { start, more, .. } => match has_more(more.as_ref(), page)? {
                true => Ok(Some(Next::Value((start + page.pages_so_far).to_string()))),
                false => Ok(None),
            },
        }
    }
}

const CONTRADICTION: &str = "the server says that there are more rows, but sent none";

/// What `more` says. Without it, a page with rows is followed by another.
fn has_more(more: Option<&Pointer>, page: &Page<'_>) -> Result<bool> {
    let Some(more) = more else {
        return Ok(!page.rows.is_empty());
    };
    let place = more.text();
    match more.find(page.answer).map(|found| (found.get(), found)) {
        Some(("true", _)) => Ok(true),
        Some(("false", _)) => Ok(false),
        Some((_, other)) => bail!(
            "{place}, which says whether there are more rows, is {}, not true or false",
            kind(other)
        ),
        None => bail!("the answer has nothing at {place}, which says whether there are more rows"),
    }
}

fn value(found: &RawValue, from: &Pointer) -> Result<Next> {
    if !is_number(found) && text(found).is_none() {
        bail!(
            "what asks for the next page, at {}, is {}, not a text or a number",
            from.text(),
            kind(found)
        );
    }
    Ok(Next::Value(found.get().to_string()))
}

/// The address with `rel="next"` in the `Link` headers (RFC 8288).
fn next_link(headers: &HeaderMap) -> Result<Option<String>> {
    for header in headers.get_all(LINK) {
        let mut rest = header.to_str().context("the Link header is not text")?;
        while let Some(start) = rest.find('<') {
            let link = &rest[start + 1..];
            let end = link.find('>').context("the Link header is cut short")?;
            let (address, after) = (&link[..end], &link[end + 1..]);
            let (parameters, others) = parameters(after);
            if parameters.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("rel")
                    && value.split(' ').any(|rel| rel.eq_ignore_ascii_case("next"))
            }) {
                return Ok(Some(address.to_string()));
            }
            rest = others;
        }
    }
    Ok(None)
}

/// The `; name="value"` of one link, and what comes after its comma.
fn parameters(text: &str) -> (Vec<(String, String)>, &str) {
    let mut parts = vec![String::new()];
    let mut in_quotes = false;
    let mut rest = "";
    for (at, c) in text.char_indices() {
        match c {
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                rest = &text[at + 1..];
                break;
            }
            ';' if !in_quotes => parts.push(String::new()),
            c => parts.last_mut().expect("starts with one").push(c),
        }
    }
    let named = parts.iter().filter_map(|part| {
        let (name, value) = part.split_once('=')?;
        Some((name.trim().to_string(), value.trim().to_string()))
    });
    (named.collect(), rest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn link(texts: &[&'static str]) -> Option<String> {
        let mut headers = HeaderMap::new();
        for text in texts {
            headers.append(LINK, HeaderValue::from_static(text));
        }
        next_link(&headers).unwrap()
    }

    #[test]
    fn the_next_link_is_found_among_others() {
        for texts in [
            &["<https://h/a?p=1>; rel=\"prev\", <https://h/a?p=3,4>; rel=\"next\""][..],
            &["<https://h/a?p=3,4>;title=\"a, b; rel=x\";REL=next"],
            &[
                "<https://h/z>; rel=last",
                "<https://h/a?p=3,4>; rel=\"start Next\"",
            ],
        ] {
            assert_eq!(
                link(texts).as_deref(),
                Some("https://h/a?p=3,4"),
                "{texts:?}"
            );
        }
        assert_eq!(link(&[]), None);
        assert_eq!(link(&["<https://h/a>; rel=\"last\"; title=\"next\""]), None);
    }
}
