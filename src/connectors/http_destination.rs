//! Publishing over HTTP: one file with `PUT`, or batches of rows as JSON with `POST`.
//!
//! What readers see, and whether a server keeps the rows of a publish that fails, is up to the
//! server. pqflow adds what it can: a file is complete before any of it is sent, and every
//! request has an `Idempotency-Key`, the same when the same rows of the same output are sent
//! again. It names the output too, not only the rows: a model that goes from one content to
//! another and back must not have the last one taken for a repeat of the first.
//!
//! Every part of the URL but its origin can be a secret, as in the address of a webhook. So
//! messages have the origin only. The headers, the client and the tries are in `http`.

mod refusals;

use crate::connectors::encoded_file::{self, in_order, Encoding};
use crate::connectors::http::{self, PrivateFolder, ANSWER_TIMEOUT};
use crate::connectors::oauth::OAuth;
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::storage::web;
use crate::util::column_types::portable_types;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::json::writer::{JsonArray, WriterBuilder};
use datafusion::prelude::DataFrame;
use futures::TryStreamExt;
use refusals::Errors;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE,
};
use reqwest::{Body, Client, Method, RequestBuilder, StatusCode, Url};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");
const DEFAULT_BATCH_ROWS: usize = 1000;
/// Bytes a second. Sending may take this long on top of the time for the answer.
const SLOWEST: u64 = 100_000;
/// An answer up to this size is read, so that the next request can use the same connection.
const SMALL_ANSWER: u64 = 64 * 1024;

pub(crate) struct Http;

struct Endpoint {
    url: Url,
    /// The scheme, host and port of `url`: all that messages show.
    origin: String,
    /// Those that the settings add to every request, marked as secrets.
    headers: HeaderMap,
    oauth: Option<OAuth>,
    sending: Sending,
    /// Where an answer lists the rows that the server refused.
    errors: Option<Errors>,
    /// The address, when it is that of one file.
    file: Option<String>,
}

enum Sending {
    /// All the rows, as one file.
    Put(Encoding),
    /// JSON arrays of at most this many rows.
    Post {
        batch_rows: usize,
        /// Of a model that appends, only the rows that the server doesn't have.
        only_new: bool,
        /// Where the keys of deleted rows go.
        delete_url: Option<Url>,
    },
}

impl DestinationType for Http {
    fn name(&self) -> &str {
        "http"
    }

    fn variables(&self) -> &[&str] {
        &["url", "delete_url", "token", "headers", "oauth"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        let own = [
            "url",
            "method",
            "batch_rows",
            "only_new",
            "delete_url",
            "token",
            "headers",
            "oauth",
            "errors",
        ];
        settings.only(&[&own, &encoded_file::KEYS[..]].concat())?;
        let text = settings.text("url")?;
        let url = web::address(text).map_err(|e| anyhow!("url {e}"))?;
        let sending = match settings.optional_text("method")? {
            None | Some("put") => {
                let of_post = ["batch_rows", "only_new", "delete_url"];
                if let Some(key) = settings.keys().find(|k| of_post.contains(k)) {
                    bail!("{key} only applies to method = \"post\"");
                }
                Sending::Put(Encoding::read(settings, url.path())?)
            }
            Some("post") => {
                if let Some(key) = settings.keys().find(|k| encoded_file::KEYS.contains(k)) {
                    bail!("{key} only applies to method = \"put\"; \"post\" sends JSON");
                }
                let batch_rows = settings.get::<usize>("batch_rows").ok().flatten();
                let batch_rows = match settings.value("batch_rows") {
                    None => DEFAULT_BATCH_ROWS,
                    Some(_) => batch_rows
                        .filter(|rows| *rows > 0)
                        .context("batch_rows must be a whole number above zero")?,
                };
                let only_new = settings.get("only_new").ok().flatten();
                let only_new = match settings.value("only_new") {
                    None => false,
                    Some(_) => only_new.context("only_new must be true or false")?,
                };
                Sending::Post {
                    batch_rows,
                    only_new,
                    delete_url: delete_url(settings, &url)?,
                }
            }
            Some(_) => bail!("method must be \"put\" or \"post\""),
        };
        let headers = http::headers(settings, &[IDEMPOTENCY_KEY])?;
        let oauth = settings.value("oauth").map(OAuth::parse).transpose()?;
        if oauth.is_some() && headers.contains_key(AUTHORIZATION) {
            bail!("oauth gets the token itself; remove token and the header \"Authorization\"");
        }
        let is_file = matches!(sending, Sending::Put(_)) && web::validate(url.as_str()).is_ok();
        Ok(Arc::new(Endpoint {
            origin: url.origin().ascii_serialization(),
            headers,
            oauth,
            file: is_file.then(|| url.to_string()),
            url,
            sending,
            errors: Errors::parse(settings)?,
        }))
    }
}

/// The token and the headers go to it as well, so it has to be on the same server.
fn delete_url(settings: &Settings, url: &Url) -> Result<Option<Url>> {
    let Some(text) = settings.optional_text("delete_url")? else {
        return Ok(None);
    };
    let deletes = web::address(text).map_err(|e| anyhow!("delete_url {e}"))?;
    if deletes.origin() != url.origin() {
        bail!("delete_url must have the scheme, host and port of url");
    }
    if deletes == *url {
        bail!("delete_url must be another address than url, or the server can't tell a delete");
    }
    Ok(Some(deletes))
}

fn post_target(url: &Url) -> String {
    format!("http post {:016x}", hash(url.as_str()))
}

fn hash(value: impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

impl Destination for Endpoint {
    fn table(&self) -> &str {
        &self.origin
    }

    fn target(&self) -> String {
        match &self.sending {
            Sending::Put(encoding) => {
                let url = hash(self.url.as_str());
                format!("http put {url:016x} {}", encoding.target())
            }
            Sending::Post { .. } => post_target(&self.url),
        }
    }

    fn file(&self) -> Option<&str> {
        self.file.as_deref()
    }

    fn deletes(&self) -> bool {
        self.deletes_apart().is_some()
    }

    fn keeps_old_rows(&self) -> bool {
        matches!(self.sending, Sending::Post { .. }) && !self.deletes()
    }

    fn deletes_apart(&self) -> Option<String> {
        match &self.sending {
            Sending::Post { delete_url, .. } => delete_url.as_ref().map(post_target),
            Sending::Put(_) => None,
        }
    }

    fn only_new(&self) -> bool {
        matches!(self.sending, Sending::Post { only_new: true, .. })
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            let requests = Requests::new(self, &self.url, rows.version)?;
            match &self.sending {
                Sending::Put(encoding) => Ok(Written {
                    rows: put(&requests, encoding, rows.all).await?,
                    replaced: true,
                }),
                Sending::Post {
                    batch_rows,
                    only_new,
                    delete_url,
                } => {
                    // First: a new row may have a value of a deleted one that has to be unique. A
                    // server that checks this would refuse the rows on every run, and never get
                    // the deletes.
                    if let (Some(url), Some(deleted)) = (delete_url, rows.deleted) {
                        let deletes = Requests::new(self, url, rows.version)?;
                        let sent = post(&deletes, *batch_rows, deleted).await;
                        sent.context("sending the keys of deleted rows")?;
                    }
                    let appended = rows.appended.filter(|_| *only_new);
                    let fewer = rows.changed.or(appended);
                    let replaced = fewer.is_none();
                    let rows = fewer.unwrap_or(rows.all);
                    let rows = post(&requests, *batch_rows, rows).await?;
                    Ok(Written { rows, replaced })
                }
            }
        })
    }
}

/// Sends all the rows as one file. It is on disk first: its length then goes ahead of it, and
/// rows that fail part way send nothing.
async fn put(requests: &Requests<'_>, encoding: &Encoding, rows: DataFrame) -> Result<u64> {
    let (df, _) = encoding.prepare(rows)?;
    let folder = PrivateFolder::new()?;
    let path = folder.path().join("rows");
    let url = path.to_str().context("the temporary folder is not UTF-8")?;
    let written = encoding.write(df, url).await?;
    let content = Content::File(&path);
    let request = Request {
        method: Method::PUT,
        media_type: encoding.media_type(),
        key: format!("{:016x}", requests.version),
        content,
    };
    requests.send(&request).await?;
    Ok(written)
}

/// Sends the rows in batches, one after another, and returns how many there were.
async fn post(requests: &Requests<'_>, batch_rows: usize, rows: DataFrame) -> Result<u64> {
    let mut sent = 0;
    match post_batches(requests, batch_rows, rows, &mut sent).await {
        Ok(()) => Ok(sent),
        Err(e) if sent == 0 => Err(e),
        Err(e) => Err(e.context(format!(
            "the server already has {sent} of the rows, and the next run sends them again"
        ))),
    }
}

async fn post_batches(
    requests: &Requests<'_>,
    batch_rows: usize,
    rows: DataFrame,
    sent: &mut u64,
) -> Result<()> {
    let (df, _) = in_order(rows)?;
    let mut stream = portable_types(df)?.execute_stream().await?;
    let mut waiting: Vec<RecordBatch> = Vec::new();
    let mut count = 0;
    let mut number = 0;
    loop {
        let next = stream.try_next().await?;
        let is_last = next.is_none();
        let mut rest = next;
        while let Some(batch) = rest.take() {
            let take = batch.num_rows().min(batch_rows - count);
            waiting.push(batch.slice(0, take));
            count += take;
            if take < batch.num_rows() {
                rest = Some(batch.slice(take, batch.num_rows() - take));
            }
            if count == batch_rows {
                requests.post_rows(number, &waiting).await?;
                *sent += count as u64;
                number += 1;
                count = 0;
                waiting.clear();
            }
        }
        if is_last {
            if count > 0 {
                requests.post_rows(number, &waiting).await?;
                *sent += count as u64;
            }
            return Ok(());
        }
    }
}

/// The requests of one publish.
struct Requests<'a> {
    endpoint: &'a Endpoint,
    /// That of the endpoint, or its `delete_url`.
    url: &'a Url,
    client: Client,
    /// Stands for the output and where it goes.
    version: u64,
}

struct Request<'a> {
    method: Method,
    media_type: &'static str,
    /// The `Idempotency-Key`.
    key: String,
    content: Content<'a>,
}

enum Content<'a> {
    File(&'a Path),
    Bytes(Vec<u8>),
}

impl Content<'_> {
    /// The body, and its length. Made for every try, as sending a file uses it up.
    async fn body(&self) -> Result<(Body, u64)> {
        match self {
            Self::Bytes(bytes) => Ok((Body::from(bytes.clone()), bytes.len() as u64)),
            Self::File(path) => {
                let file = tokio::fs::File::open(path).await;
                let file = file.context("opening the temporary file")?;
                let length = file.metadata().await?.len();
                Ok((Body::from(file), length))
            }
        }
    }
}

impl<'a> Requests<'a> {
    fn new(endpoint: &'a Endpoint, url: &'a Url, version: Option<&str>) -> Result<Self> {
        // A view has no output, so each of its publishes is another one.
        let version = match version {
            Some(version) => version.to_string(),
            None => format!("{:?}", SystemTime::now().duration_since(UNIX_EPOCH)?),
        };
        Ok(Self {
            endpoint,
            url,
            client: http::client()?,
            version: hash((version, url.as_str())),
        })
    }

    async fn post_rows(&self, number: u64, rows: &[RecordBatch]) -> Result<()> {
        let builder = WriterBuilder::new().with_explicit_nulls(true);
        let mut writer = builder.build::<_, JsonArray>(Vec::new());
        writer.write_batches(&rows.iter().collect::<Vec<_>>())?;
        writer.finish()?;
        let json = writer.into_inner();
        // The rows are in the key as well: after a failure, a run sends all the rows of an output
        // that it first sent only the changed rows of.
        let key = format!("{:016x}-{number}-{:016x}", self.version, hash(&json));
        let request = Request {
            method: Method::POST,
            media_type: "application/json",
            key,
            content: Content::Bytes(json),
        };
        self.send(&request).await
    }

    /// Only 2xx is a success, unless the answer says that rows were refused. 429 and 503 ask to come later, so the request is sent again.
    async fn send(&self, request: &Request<'_>) -> Result<()> {
        let is_busy = |status| {
            [
                StatusCode::TOO_MANY_REQUESTS,
                StatusCode::SERVICE_UNAVAILABLE,
            ]
            .contains(&status)
        };
        let made = || self.made(request);
        let response = match &self.endpoint.oauth {
            None => http::send(is_busy, "token, headers or oauth", made).await?,
            Some(oauth) => oauth.send(&self.client, is_busy, made).await?,
        };
        let errors = self.endpoint.errors.as_ref();
        if refusals::can_refuse(response.status(), errors) {
            return refusals::check(response, errors, &self.secrets().await).await;
        }
        if response.content_length().is_some_and(|n| n <= SMALL_ANSWER) {
            // The rows have arrived, whatever becomes of the rest of the answer.
            let _ = response.bytes().await;
        }
        Ok(())
    }

    /// What no message may have, though the server was sent it.
    async fn secrets(&self) -> Vec<String> {
        let headers = self.endpoint.headers.values();
        let headers = headers.map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
        let segments = self.url.path_segments().into_iter().flatten();
        let segments = segments.map(str::to_string);
        let query = self.url.query_pairs().map(|(_, value)| value.into_owned());
        let mut texts: Vec<String> = headers.chain(segments).chain(query).collect();
        if let Some(oauth) = &self.endpoint.oauth {
            texts.extend(oauth.secrets().await);
        }
        refusals::secrets_in(texts)
    }

    async fn made(&self, request: &Request<'_>) -> Result<RequestBuilder> {
        let (body, length) = request.content.body().await?;
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(request.media_type));
        headers.insert(CONTENT_LENGTH, HeaderValue::from(length));
        headers.insert(IDEMPOTENCY_KEY, HeaderValue::from_str(&request.key)?);
        for (name, value) in &self.endpoint.headers {
            headers.insert(name, value.clone());
        }
        Ok(self
            .client
            .request(request.method.clone(), self.url.clone())
            .headers(headers)
            .timeout(ANSWER_TIMEOUT + Duration::from_secs(length / SLOWEST))
            .body(body))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint(text: &str) -> Result<Arc<dyn Destination>> {
        let settings = Settings::new("an http destination".to_string(), text.parse().unwrap());
        Http.parse(&settings)
    }

    #[test]
    fn the_target_tells_addresses_apart_without_showing_them() {
        let target = |text: &str| endpoint(text).unwrap().target();
        let put = target("url = \"https://h/hunter2.csv?key=1\"");
        assert!(put.starts_with("http put ") && !put.contains("hunter2"));
        assert_eq!(
            put,
            target("url = \"https://h/hunter2.csv?key=1\"\ntoken = \"t\"")
        );
        for other in [
            "url = \"https://h/hunter2.csv?key=2\"",
            "url = \"https://h/hunter2.csv?key=1\"\ndelimiter = \";\"",
            "url = \"https://h/hunter2.csv?key=1\"\nmethod = \"post\"",
        ] {
            assert_ne!(put, target(other), "{other}");
        }
        let batches = "url = \"https://h/hunter2.csv\"\nmethod = \"post\"\nbatch_rows";
        assert_eq!(
            target(&format!("{batches} = 1")),
            target(&format!("{batches} = 2"))
        );
    }

    #[test]
    fn only_an_address_of_one_file_is_a_file() {
        let file = |text: &str| endpoint(text).unwrap().file().map(str::to_string);
        assert_eq!(
            file("url = \"https://H/a.csv\"").as_deref(),
            Some("https://h/a.csv")
        );
        assert_eq!(file("url = \"https://h/a.csv?key=1\""), None);
        assert_eq!(file("url = \"https://h/a.csv\"\nmethod = \"post\""), None);
    }
}
