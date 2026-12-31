//! Asks for one page after another, until the server says that it was the last.

use crate::connectors::http::{self, ANSWER_TIMEOUT};
use crate::connectors::http_api::answer::{items, kind, text};
use crate::connectors::http_api::each::Each;
use crate::connectors::http_api::incremental::Since;
use crate::connectors::http_api::paging::{Next, Page, Parameter};
use crate::connectors::http_api::rows::Rows;
use crate::connectors::http_api::{Api, Body};
use anyhow::{anyhow, bail, Context, Result};
use datafusion::catalog::TableProvider;
use datafusion::prelude::DataFrame;
use reqwest::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, StatusCode, Url};
use serde_json::value::RawValue;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// All the rows, or those from `since` on, as a table.
pub(super) async fn read(api: &Api, since: Option<Since>) -> Result<Arc<dyn TableProvider>> {
    let mut rows = Rows::new(api.columns.as_ref(), None)?;
    read_pages(api, &http::client()?, &api.url, since, &mut rows).await?;
    rows.table().await
}

/// The rows of the address of each value that `parent`, the other source, has. An error says
/// which one it was by its place in the order, as the value can be anybody's.
pub(super) async fn read_each(
    api: &Api,
    each: &Each,
    parent: &DataFrame,
) -> Result<Arc<dyn TableProvider>> {
    let client = http::client()?;
    let values = each.values(parent).await?;
    let mut rows = Rows::new(api.columns.as_ref(), Some(values.field))?;
    let count = values.all.len();
    for (index, value) in values.all.into_iter().enumerate() {
        let read = async {
            let url = each.address(&api.url, &value)?;
            rows.start(value);
            read_pages(api, &client, &url, None, &mut rows).await
        };
        read.await
            .with_context(|| format!("value {} of {count}", index + 1))?;
    }
    rows.table().await
}

async fn read_pages(
    api: &Api,
    client: &Client,
    url: &Url,
    since: Option<Since>,
    rows: &mut Rows<'_>,
) -> Result<()> {
    let mut request = Request::first(api, url, since)?;
    let mut last = Last::default();
    for number in 1.. {
        let next = read_page(api, client, &request, rows, &mut last, number);
        // Without paging there is one answer, and no need to say which.
        let next = next.await.map_err(|e| match api.paging {
            Some(_) => e.context(format!("page {number}")),
            None => e,
        })?;
        let Some(next) = next else {
            break;
        };
        if number as usize == api.max_pages {
            bail!(
                "there are more rows after {} pages; set max_pages to read more",
                api.max_pages
            );
        }
        request = request
            .next(api, next)
            .with_context(|| format!("page {number}"))?;
    }
    Ok(())
}

/// What the last page was, to tell when a server sends it again.
#[derive(Default)]
struct Last {
    rows: Option<u64>,
    next: Option<Next>,
    count: u64,
}

async fn read_page(
    api: &Api,
    client: &Client,
    request: &Request,
    rows: &mut Rows<'_>,
    last: &mut Last,
    number: u64,
) -> Result<Option<Next>> {
    let is_busy = |s: StatusCode| s == StatusCode::TOO_MANY_REQUESTS || s.is_server_error();
    let response = match &api.oauth {
        None => {
            let login = "token, user and password, headers or oauth";
            let made = || async { request.made(api, client) };
            http::send(is_busy, login, made).await?
        }
        Some(oauth) => {
            let mut token = oauth.token(client, None).await?;
            let ask = async |token: &HeaderValue| {
                let made = || async {
                    let request = request.made(api, client)?;
                    Ok(request.header(AUTHORIZATION, token.clone()))
                };
                http::answer(is_busy, made).await
            };
            let mut response = ask(&token).await?;
            // It may have run out since the last page.
            if response.status() == StatusCode::UNAUTHORIZED {
                token = oauth.token(client, Some(&token)).await?;
                response = ask(&token).await?;
            }
            http::accepted(response, "oauth")?
        }
    };
    let headers = response.headers().clone();
    let answer = response.bytes().await;
    let answer = answer.map_err(|_| anyhow!("the connection broke during the server's answer"))?;
    let answer: &RawValue =
        serde_json::from_slice(&answer).map_err(|_| anyhow!("the server's answer is not JSON"))?;
    let page = rows_of(api, answer)?;
    rows.add(&page)?;
    let Some(paging) = &api.paging else {
        return Ok(None);
    };
    last.count += page.len() as u64;
    let next = paging.next(&Page {
        headers: &headers,
        answer,
        rows: &page,
        rows_so_far: last.count,
        pages_so_far: number,
    })?;
    let hash = (!page.is_empty()).then(|| hash(&page));
    let is_same_page = hash.is_some() && hash == last.rows;
    if is_same_page || (next.is_some() && next == last.next) {
        bail!(
            "the server sent the same page again, so it doesn't understand what asks for the \
             next one; check paging"
        );
    }
    (last.rows, last.next) = (hash, next.clone());
    Ok(next)
}

fn rows_of<'a>(api: &Api, answer: &'a RawValue) -> Result<Vec<&'a RawValue>> {
    let Some(pointer) = &api.rows else {
        return items(answer).with_context(|| {
            let kind = kind(answer);
            format!("the answer is {kind}, not a list of rows; set rows to where they are in it")
        });
    };
    let place = pointer.text();
    let found = pointer.find(answer);
    let found = found.with_context(|| format!("the answer has no rows at {place}"))?;
    items(found).with_context(|| format!("{place} is {}, not a list of rows", kind(found)))
}

fn hash(rows: &[&RawValue]) -> u64 {
    let mut hasher = DefaultHasher::new();
    for row in rows {
        row.get().hash(&mut hasher);
    }
    hasher.finish()
}

struct Request {
    url: Url,
    body: Option<Body>,
}

impl Request {
    fn first(api: &Api, url: &Url, since: Option<Since>) -> Result<Self> {
        let mut request = Self {
            url: url.clone(),
            body: api.body.clone(),
        };
        if let (Some(incremental), Some(since)) = (&api.incremental, since) {
            request.set(&incremental.sent, incremental.value(since)?);
        }
        match api.paging.as_ref().and_then(|paging| paging.first()) {
            Some(first) => request.next(api, first),
            None => Ok(request),
        }
    }

    fn next(mut self, api: &Api, next: Next) -> Result<Self> {
        let value = match next {
            Next::Address(address) => {
                let url = self.url.join(&address);
                let url = url.map_err(|_| anyhow!("the next address is not a web address"))?;
                if url.origin() != api.url.origin() {
                    bail!("the next address is on another server, which must not get the login");
                }
                self.url = url;
                return Ok(self);
            }
            Next::Value(value) => value,
        };
        let Some(sent) = api.paging.as_ref().and_then(|paging| paging.parameter()) else {
            return Ok(self);
        };
        self.set(sent, RawValue::from_string(value)?);
        Ok(self)
    }

    fn set(&mut self, sent: &Parameter, value: Box<RawValue>) {
        match &mut self.body {
            Some(body) if sent.in_body => {
                body.insert(sent.name.clone(), value);
            }
            _ => {
                let plain = text(&value).unwrap_or_else(|| value.get().to_string());
                self.url = with_parameter(&self.url, &sent.name, &plain);
            }
        }
    }

    fn made(&self, api: &Api, client: &Client) -> Result<reqwest::RequestBuilder> {
        let mut request = match &self.body {
            None => client.get(self.url.clone()),
            Some(body) => client
                .post(self.url.clone())
                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                .body(serde_json::to_vec(body)?),
        };
        if let Some((user, password)) = &api.login {
            request = request.basic_auth(user, Some(password));
        }
        let headers = api.headers.clone();
        Ok(request.headers(headers).timeout(ANSWER_TIMEOUT))
    }
}

/// `url` with this parameter, in place of one of the same name.
fn with_parameter(url: &Url, name: &str, value: &str) -> Url {
    let others = url.query_pairs().filter(|(other, _)| other != name);
    let others: Vec<_> = others
        .map(|(n, v)| (n.into_owned(), v.into_owned()))
        .collect();
    let mut url = url.clone();
    url.query_pairs_mut()
        .clear()
        .extend_pairs(others)
        .append_pair(name, value);
    url
}
