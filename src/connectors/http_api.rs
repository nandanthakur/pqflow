//! Web APIs that answer with JSON, as sources: `pages` asks for one page after another, `paging`
//! says how the next one is asked for, `answer` finds the rows in what comes back, and `rows`
//! keeps them on disk as the table that models read. `services` has the settings of well-known
//! APIs.
//!
//! What matters most here is never to have fewer rows without an error, as nobody would notice.
//! So whatever doesn't clearly say that a page was the last one is an error: a cursor of another
//! kind, the same page twice, or more pages than `max_pages`. That a page has fewer rows than
//! were asked for says nothing, as many services cap a page.
//!
//! The login goes to one address: redirects are not followed, and the address of a next page must
//! be on the same server. Any part of the URL but its origin can be a secret, and so can every
//! setting, so errors and the catalog have the origin only.
//!
//! An API has no queries, so it is read whole when it is opened, once in a command.

mod answer;
mod pages;
mod paging;
mod rows;
mod services;

use crate::connectors::http;
use crate::project::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
use answer::Pointer;
use anyhow::{bail, Context, Result};
use datafusion::catalog::TableProvider;
use paging::Paging;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use reqwest::Url;
use rows::Columns;
use serde_json::value::{to_raw_value, RawValue};
use std::collections::BTreeMap;
use std::sync::Arc;

const DEFAULT_MAX_PAGES: usize = 1000;

pub(crate) struct HttpApi;

/// One list of rows of a web API.
struct Api {
    url: Url,
    headers: HeaderMap,
    login: Option<(String, String)>,
    /// What a `POST` sends; `None` for a `GET`.
    body: Option<Body>,
    /// Where the rows are; the answer itself is the list when it is `None`.
    rows: Option<Pointer>,
    paging: Option<Paging>,
    max_pages: usize,
    columns: Option<Columns>,
}

/// The fields of a JSON object, each as it is written.
type Body = BTreeMap<String, Box<RawValue>>;

const KEYS: [&str; 13] = [
    "service",
    "path",
    "url",
    "method",
    "body",
    "token",
    "user",
    "password",
    "headers",
    "rows",
    "paging",
    "max_pages",
    "columns",
];

impl SourceType for HttpApi {
    fn name(&self) -> &str {
        "http_api"
    }

    fn variables(&self) -> &[&str] {
        &[
            "url", "path", "token", "user", "password", "headers", "body",
        ]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        if settings.value("freshness").is_some() {
            bail!(
                "freshness does not apply to a http_api source: a web API has no file age to check"
            );
        }
        settings.only(&KEYS)?;
        let (settings, url) = &services::with_service(settings)?;
        let mut headers = http::headers(settings, &[CONTENT_TYPE])?;
        let login = login(settings, &headers)?;
        // Some services refuse a request that doesn't say what sends it.
        let program = concat!("pqflow/", env!("CARGO_PKG_VERSION"));
        for (name, value) in [(USER_AGENT, program), (ACCEPT, "application/json")] {
            headers
                .entry(name)
                .or_insert(HeaderValue::from_static(value));
        }
        let body = body(settings)?;
        let max_pages = settings.get::<usize>("max_pages").ok().flatten();
        let max_pages = match settings.value("max_pages") {
            None => DEFAULT_MAX_PAGES,
            Some(_) => max_pages
                .filter(|pages| *pages > 0)
                .context("max_pages must be a whole number above zero")?,
        };
        // An empty pointer is the whole answer, for a service whose rows are elsewhere.
        let rows = settings.optional_text("rows")?;
        let rows = rows.filter(|text| !text.is_empty());
        let paging = settings.value("paging");
        Ok(Arc::new(Api {
            url: url.clone(),
            headers,
            login,
            rows: rows.map(|text| Pointer::parse("rows", text)).transpose()?,
            paging: paging
                .map(|paging| Paging::parse(paging, body.is_some()))
                .transpose()?,
            body,
            max_pages,
            columns: settings.value("columns").map(Columns::parse).transpose()?,
        }))
    }
}

/// `user` and `password`. Nothing else may set the header that they are sent in.
fn login(settings: &Settings, headers: &HeaderMap) -> Result<Option<(String, String)>> {
    let user = settings.optional_text("user")?;
    let password = settings.optional_text("password")?;
    let (user, password) = match (user, password) {
        (None, None) => return Ok(None),
        (Some(user), password) => (user, password.unwrap_or_default()),
        (None, Some(_)) => bail!("password needs a user"),
    };
    if headers.contains_key(AUTHORIZATION) {
        bail!("user and password set the login that token or the header \"Authorization\" sets; use one of them");
    }
    // The server would take what follows it for the password.
    if user.contains(':') {
        bail!("user can't have a colon in it");
    }
    Ok(Some((user.to_string(), password.to_string())))
}

fn body(settings: &Settings) -> Result<Option<Body>> {
    let body = settings.value("body");
    match settings.optional_text("method")? {
        None | Some("get") if body.is_some() => {
            bail!("body only applies to method = \"post\"")
        }
        None | Some("get") => Ok(None),
        Some("post") => match body {
            None => Ok(Some(Body::new())),
            Some(toml::Value::Table(body)) => {
                let fields = body
                    .iter()
                    .map(|(name, value)| Ok((name.clone(), to_raw_value(&json(value)?)?)));
                fields.collect::<Result<_>>().map(Some)
            }
            Some(other) => bail!("body must be a table, got {}", other.type_str()),
        },
        Some(_) => bail!("method must be \"get\" or \"post\""),
    }
}

/// A date of TOML is a text in JSON, which has none.
fn json(value: &toml::Value) -> Result<serde_json::Value> {
    use serde_json::Value;
    Ok(match value {
        toml::Value::String(text) => Value::from(text.as_str()),
        toml::Value::Integer(number) => Value::from(*number),
        toml::Value::Float(number) if number.is_finite() => Value::from(*number),
        toml::Value::Float(_) => bail!("body has a number that JSON can't have"),
        toml::Value::Boolean(flag) => Value::from(*flag),
        toml::Value::Datetime(at) => Value::from(at.to_string()),
        toml::Value::Array(items) => items.iter().map(json).collect::<Result<_>>()?,
        toml::Value::Table(fields) => {
            let fields = fields
                .iter()
                .map(|(name, value)| Ok((name.clone(), json(value)?)));
            Value::Object(fields.collect::<Result<_>>()?)
        }
    })
}

impl Source for Api {
    fn open<'a>(&'a self, _: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(pages::read(self))
    }

    fn place(&self) -> Place {
        Place::Url(self.url.origin().ascii_serialization())
    }

    fn reads_on_open(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(text: &str) -> String {
        let settings = Settings::new("a http_api source".to_string(), text.parse().unwrap());
        match HttpApi.parse(&settings) {
            Ok(_) => panic!("no error for {text}"),
            Err(e) => format!("{e:#}"),
        }
    }

    #[test]
    fn a_setting_that_cannot_work_is_an_error_without_its_secrets() {
        for (rest, expected) in [
            ("body = { a = 1 }", "body only applies to method = \"post\""),
            ("method = \"put\"", "method must be \"get\" or \"post\""),
            (
                "method = \"post\"\nbody = \"hunter2\"",
                "body must be a table, got string",
            ),
            ("password = \"hunter2\"", "password needs a user"),
            ("user = \"hunter2:x\"", "user can't have a colon in it"),
            (
                "user = \"hunter2\"\ntoken = \"hunter2\"",
                "user and password set the login that token",
            ),
            (
                "max_pages = 0",
                "max_pages must be a whole number above zero",
            ),
            (
                "rows = \"data\"",
                "rows must be a JSON pointer, such as \"/data\"",
            ),
            (
                "freshness = \"1h\"",
                "freshness does not apply to a http_api source",
            ),
            (
                "path = \"x\"",
                "path needs a service; without one, url is the whole address",
            ),
            ("paging = \"link\"", "paging must be a table"),
            (
                "paging = { type = \"links\" }",
                "paging needs a type: link, next_url, cursor,",
            ),
            (
                "paging = { type = \"link\", from = \"/a\" }",
                "\"from\" does not apply to paging of type \"link\"",
            ),
            (
                "paging = { type = \"cursor\", from = \"/a\" }",
                "paging of type \"cursor\" needs a parameter",
            ),
            (
                "paging = { type = \"page\", parameter = \"p\", in = \"query\" }",
                "in only applies to method = \"post\"",
            ),
            ("columns = {}", "columns is empty"),
            (
                "columns = { a = \"binary\" }",
                "column \"a\": JSON has no binary values",
            ),
            (
                "columns = { a = { type = \"text\", from = \"b\" } }",
                "column \"a\": from must be a JSON pointer",
            ),
            (
                "columns = { a = { from = \"/b\" } }",
                "column \"a\": needs a type",
            ),
        ] {
            let error = error(&format!("url = \"https://h/hunter2?key=hunter2\"\n{rest}"));
            assert!(error.contains(expected), "{rest}: {error}");
            assert!(!error.contains("hunter2"), "{rest}: {error}");
        }
        assert!(error("url = \"http://example.com/a\"").contains("url uses plain http://"));
    }

    #[test]
    fn a_body_keeps_what_toml_can_say() {
        let text = "a = 1\nb = [1.5, \"x\"]\nc = { d = true }\ne = 2026-01-05";
        let value = json(&toml::Value::Table(text.parse().unwrap())).unwrap();
        let expected = "{\"a\":1,\"b\":[1.5,\"x\"],\"c\":{\"d\":true},\"e\":\"2026-01-05\"}";
        assert_eq!(value.to_string(), expected);
    }
}
