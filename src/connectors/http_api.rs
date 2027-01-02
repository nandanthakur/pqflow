//! Web APIs that answer with JSON, as sources: `pages` asks for one page after another, `paging`
//! says how the next one is asked for, `answer` finds the rows in what comes back, and `rows`
//! keeps them on disk as the table that models read. `incremental` asks only for the rows since
//! a time, `each` reads an address for every value of another source, `keep` only for the values that are new, and `connectors::oauth`
//! gets the token. `services` has the settings of well-known APIs.
//!
//! What matters most here is never to have fewer rows without an error, as nobody would notice.
//! So whatever doesn't clearly say that a page was the last one is an error: a cursor of another
//! kind, the same page twice, or more pages than `max_pages`. That a page has fewer rows than
//! were asked for says nothing, as many services cap a page.
//!
//! The login goes to one address, and that of `oauth` to its `token_url`: redirects are not followed, and the address of a next page must
//! be on the same server. Any part of the URL but its origin can be a secret, and so can every
//! setting, so errors and the catalog have the origin only.
//!
//! An API has no queries, so it is read whole when it is opened, once in a command. With
//! `incremental` it can be asked for the rows since a time, and is read by the first scan.

mod answer;
mod each;
mod incremental;
mod keep;
mod pages;
mod paging;
mod rows;
mod services;

use crate::connectors::http;
use crate::connectors::oauth::OAuth;
use crate::project::connector::{
    BoxFuture, Opening, Place, Settings, Source, SourceType, FRESHNESS_NEEDS_COLUMN,
};
use answer::{find, Pointer};
use anyhow::{bail, Context, Result};
use datafusion::catalog::TableProvider;
use datafusion::prelude::DataFrame;
use each::Each;
use incremental::{Incremental, SinceTable};
use keep::KeepTable;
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
    oauth: Option<OAuth>,
    /// What a `POST` sends; `None` for a `GET`.
    body: Option<Body>,
    /// Where the rows are; the answer itself is the list when it is `None`.
    rows: Option<Pointer>,
    paging: Option<Paging>,
    max_pages: usize,
    columns: Option<Columns>,
    incremental: Option<Arc<Incremental>>,
    each: Option<Each>,
}

/// The API as a source. The table of one with `incremental` keeps it, to ask it later.
struct ApiSource(Arc<Api>);

/// The fields of a JSON object, each as it is written.
type Body = BTreeMap<String, Box<RawValue>>;

const KEYS: [&str; 16] = [
    "service",
    "path",
    "url",
    "method",
    "body",
    "token",
    "user",
    "password",
    "headers",
    "oauth",
    "rows",
    "paging",
    "max_pages",
    "columns",
    "incremental",
    "each",
];

impl SourceType for HttpApi {
    fn name(&self) -> &str {
        "http_api"
    }

    fn variables(&self) -> &[&str] {
        &[
            "url", "path", "token", "user", "password", "headers", "oauth", "body",
        ]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        if settings.value("freshness").is_some() {
            bail!(FRESHNESS_NEEDS_COLUMN);
        }
        settings.only(&KEYS)?;
        let (settings, url) = &services::with_service(settings)?;
        let mut headers = http::headers(settings, &[CONTENT_TYPE])?;
        let login = login(settings, &headers)?;
        let oauth = settings.value("oauth").map(OAuth::parse).transpose()?;
        if oauth.is_some() && (login.is_some() || headers.contains_key(AUTHORIZATION)) {
            bail!(
                "oauth gets the token itself; remove token, user and the header \"Authorization\""
            );
        }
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
        let paging = paging
            .map(|paging| Paging::parse(paging, body.is_some()))
            .transpose()?;
        if let Some(sent) = paging.as_ref().and_then(Paging::parameter) {
            sent.check("paging", body.as_ref())?;
        }
        let columns = settings.value("columns").map(Columns::parse).transpose()?;
        let incremental = match settings.value("incremental") {
            None => None,
            Some(value) => {
                let schema = columns.as_ref().map(Columns::schema);
                let incremental = Incremental::parse(value, schema.as_deref(), body.is_some())?;
                is_free(&incremental, url, body.as_ref(), paging.as_ref())?;
                Some(Arc::new(incremental))
            }
        };
        let each = settings.value("each");
        if each.is_some() && incremental.is_some() {
            bail!("each and incremental can't be used together");
        }
        let each = each.map(|each| Each::parse(each, url, body.as_ref(), columns.as_ref()));
        let each = each.transpose()?;
        Ok(Arc::new(ApiSource(Arc::new(Api {
            url: url.clone(),
            headers,
            login,
            oauth,
            rows: rows.map(|text| Pointer::parse("rows", text)).transpose()?,
            paging,
            body,
            max_pages,
            columns,
            incremental,
            each,
        }))))
    }
}

/// Nothing else may set the parameter that says where to start. A fixed start in the address
/// would come and go with the one that is sent, and so would the rows before it.
fn is_free(
    incremental: &Incremental,
    url: &Url,
    body: Option<&Body>,
    paging: Option<&Paging>,
) -> Result<()> {
    let sent = &incremental.sent;
    let name = &sent.name;
    sent.check("incremental", body)?;
    let paged = paging.and_then(Paging::parameter);
    if paged.is_some_and(|paged| paged.overlaps(sent)) {
        bail!("paging and incremental both set the parameter \"{name}\"");
    }
    let is_set = match (body, &sent.in_body) {
        (Some(body), Some(place)) => match place.split() {
            (first, []) => body.contains_key(first),
            (first, rest) => body.get(first).is_some_and(|v| find(v, rest).is_some()),
        },
        _ => url.query_pairs().any(|(set, _)| set == name.as_str()),
    };
    if is_set {
        bail!(
            "incremental sets the parameter \"{name}\", which the address or body has already; \
             to leave out old rows, filter them in the model"
        );
    }
    Ok(())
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

impl Source for ApiSource {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        let api = &self.0;
        if let (Some(incremental), Some(columns)) = (&api.incremental, &api.columns) {
            let (api, incremental) = (Arc::clone(api), Arc::clone(incremental));
            let table = SinceTable::new(opening.name, api, incremental, columns.schema());
            return Box::pin(async move { Ok(Arc::new(table) as Arc<dyn TableProvider>) });
        }
        if api.each.is_some() {
            return Box::pin(async { bail!("each needs the rows of its source") });
        }
        Box::pin(pages::read(api, None))
    }

    fn open_with<'a>(
        &'a self,
        opening: Opening<'a>,
        rows: &'a DataFrame,
    ) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        match &self.0.each {
            Some(each) => Box::pin(async move {
                let values = each.values(rows).await?;
                let columns = self.0.columns.as_ref().filter(|_| each.keep);
                let Some(columns) = columns else {
                    return pages::read_each(&self.0, values).await;
                };
                let schema = columns.schema_after(values.fields.clone());
                let table = KeepTable::new(opening.name, Arc::clone(&self.0), values, schema);
                Ok(Arc::new(table) as Arc<dyn TableProvider>)
            }),
            None => self.open(opening),
        }
    }

    fn reads_source(&self) -> Option<&str> {
        self.0.each.as_ref().map(|each| each.source.as_str())
    }

    fn keeps(&self) -> Option<&str> {
        let each = self.0.each.as_ref().filter(|each| each.keep);
        each.map(|each| each.column.as_str())
    }

    fn keeps_until(&self) -> Option<&str> {
        self.0.each.as_ref()?.changed.as_deref()
    }

    fn place(&self) -> Place {
        Place::Url(self.0.url.origin().ascii_serialization())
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
            ("oauth = \"hunter2\"", "oauth must be a table, got string"),
            (
                "token = \"hunter2\"\noauth = { token_url = \"https://h\", client_id = \"a\", client_secret = \"b\" }",
                "oauth gets the token itself; remove token",
            ),
            ("freshness = \"1h\"", "freshness needs a column here"),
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
            ("each = \"tickets\"", "each must be a table such as"),
            ("each = { source = \"t\" }", "each needs a column"),
            (
                "each = { source = \"t\", column = \"id\" }",
                "each needs columns",
            ),
            (
                "columns = { a = \"text\" }\neach = { source = \"t\", column = \"id\" }",
                "each needs {id} in the path or the query of the address, or in a text of body",
            ),
            (
                "columns = { a = \"text\" }\neach = { source = \"t\", column = \"id\", keep = \"yes\" }",
                "keep",
            ),
            (
                "columns = { id = \"text\" }\neach = { source = \"t\", column = \"id\" }",
                "columns has \"id\", which is the column of each",
            ),
            (
                "columns = { a = \"text\" }\neach = { source = \"t\", column = \"a b\" }",
                "column of each can only have letters",
            ),
            (
                "columns = { at = \"date\" }\neach = { source = \"t\", column = \"id\" }\n\
                 incremental = { column = \"at\", parameter = \"since\" }",
                "each and incremental can't be used together",
            ),
            (
                "columns = { a = \"binary\" }",
                "column \"a\": JSON has no binary values",
            ),
            (
                "columns = { a = { type = \"text\", from = \"b\" } }",
                "column \"a\": from must be a JSON pointer",
            ),
            (
                "incremental = \"at\"",
                "incremental must be a table such as",
            ),
            (
                "incremental = { column = \"at\" }",
                "incremental needs a parameter",
            ),
            (
                "incremental = { column = \"at\", parameter = \"since\" }",
                "incremental needs columns",
            ),
            (
                "columns = { b = \"date\" }\nincremental = { column = \"at\", parameter = \"since\" }",
                "columns has no \"at\"",
            ),
            (
                "columns = { at = \"text\" }\nincremental = { column = \"at\", parameter = \"since\" }",
                "column \"at\" must be a timestamp, a date or a bigint",
            ),
            (
                "columns = { at = \"date\" }\nincremental = { column = \"at\", parameter = \"key\" }",
                "the parameter \"key\", which the address or body has already",
            ),
            (
                "columns = { at = \"date\" }\nincremental = { column = \"at\", parameter = \"p\" }\n\
                 paging = { type = \"page\", parameter = \"p\" }",
                "paging and incremental both set the parameter \"p\"",
            ),
            (
                "columns = { at = \"date\" }\n\
                 incremental = { column = \"at\", parameter = \"p\", format = \"iso\" }",
                "format of incremental must be \"rfc3339\"",
            ),
            (
                "columns = { at = \"bigint\" }\n\
                 incremental = { column = \"at\", parameter = \"p\", format = \"unix\" }",
                "format of incremental only applies to a timestamp or a date",
            ),
            (
                "method = \"post\"\nbody = { v = \"hunter2\" }\n\
                 paging = { type = \"page\", parameter = \"/v/p\" }",
                "parameter of paging is \"/v/p\", but body has a text on the way there",
            ),
            (
                "method = \"post\"\nbody = { v = { w = [1] } }\n\
                 paging = { type = \"page\", parameter = \"/v/w/0\" }",
                "but body has a list on the way there",
            ),
            (
                "columns = { at = \"date\" }\nmethod = \"post\"\nbody = { v = { since = \"\" } }\n\
                 incremental = { column = \"at\", parameter = \"/v/since\" }",
                "the parameter \"/v/since\", which the address or body has already",
            ),
            (
                "columns = { at = \"date\" }\nmethod = \"post\"\n\
                 incremental = { column = \"at\", parameter = \"/p/since\" }\n\
                 paging = { type = \"page\", parameter = \"p\" }",
                "paging and incremental both set the parameter \"/p/since\"",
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
