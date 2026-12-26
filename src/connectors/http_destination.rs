//! Publishing over HTTP: one file with `PUT`, or batches of rows as JSON with `POST`.
//!
//! What readers see, and whether a server keeps the rows of a publish that fails, is up to the
//! server. pqflow adds what it can: a file is complete before any of it is sent, and every
//! request has an `Idempotency-Key`, the same when the same rows of the same output are sent
//! again. It names the output too, not only the rows: a model that goes from one content to
//! another and back must not have the last one taken for a repeat of the first.
//!
//! Every part of the URL but its origin can be a secret, as in the address of a webhook. So
//! messages have the origin only, and never the error of `reqwest`, which has the URL.

use crate::connectors::encoded_file::{self, in_order, Encoding};
use crate::project::connector::{BoxFuture, Destination, DestinationType, Rows, Settings, Written};
use crate::storage::web;
use crate::util::column_types::portable_types;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::json::writer::{JsonArray, WriterBuilder};
use datafusion::prelude::DataFrame;
use futures::TryStreamExt;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST,
    RETRY_AFTER, TRANSFER_ENCODING,
};
use reqwest::{redirect, Body, Client, Method, Response, StatusCode, Url};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");
const DEFAULT_BATCH_ROWS: usize = 1000;
/// Tries after the first one when the server answers 429 or 503.
const RETRIES: u32 = 3;
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
/// A server that asks for a longer wait gets its rows from the next run.
const LONGEST_RETRY_DELAY: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long an answer may take, on top of the time that sending takes at `SLOWEST` bytes a second.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(300);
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
    sending: Sending,
    /// The address, when it is that of one file.
    file: Option<String>,
}

enum Sending {
    /// All the rows, as one file.
    Put(Encoding),
    /// JSON arrays of at most this many rows.
    Post { batch_rows: usize },
}

impl DestinationType for Http {
    fn name(&self) -> &str {
        "http"
    }

    fn variables(&self) -> &[&str] {
        &["url", "token", "headers"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        let own = ["url", "method", "batch_rows", "token", "headers"];
        settings.only(&[&own, &encoded_file::KEYS[..]].concat())?;
        let text = settings.text("url")?;
        let url = web::destination(text).map_err(|e| anyhow!("url {e}"))?;
        let sending = match settings.optional_text("method")? {
            None | Some("put") => {
                if settings.value("batch_rows").is_some() {
                    bail!("batch_rows only applies to method = \"post\"");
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
                Sending::Post { batch_rows }
            }
            Some(_) => bail!("method must be \"put\" or \"post\""),
        };
        let is_file = matches!(sending, Sending::Put(_)) && web::validate(url.as_str()).is_ok();
        Ok(Arc::new(Endpoint {
            origin: url.origin().ascii_serialization(),
            headers: headers(settings)?,
            file: is_file.then(|| url.to_string()),
            url,
            sending,
        }))
    }
}

/// The headers of `token` and `headers`. Errors have their names, never their values.
fn headers(settings: &Settings) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    if let Some(token) = settings.optional_text("token")? {
        headers.insert(AUTHORIZATION, secret(&format!("Bearer {token}"), "token")?);
    }
    let written = match settings.value("headers") {
        None => return Ok(headers),
        Some(toml::Value::Table(written)) => written,
        Some(other) => bail!(
            "headers must be a table of names and texts, got {}",
            other.type_str()
        ),
    };
    for (name, value) in written {
        let toml::Value::String(value) = value else {
            bail!(
                "header \"{name}\" must be a string, got {}",
                value.type_str()
            );
        };
        let header = HeaderName::from_bytes(name.as_bytes());
        let header = header.map_err(|_| anyhow!("\"{name}\" can't be the name of a header"))?;
        if [CONTENT_LENGTH, TRANSFER_ENCODING, HOST, IDEMPOTENCY_KEY].contains(&header) {
            bail!("header \"{name}\" is set by pqflow");
        }
        if headers.contains_key(&header) {
            match header == AUTHORIZATION {
                true => bail!("header \"{name}\" is what token sets; use one of them"),
                false => bail!("header \"{name}\" is there twice"),
            }
        }
        headers.insert(header, secret(value, &format!("header \"{name}\""))?);
    }
    Ok(headers)
}

fn secret(text: &str, what: &str) -> Result<HeaderValue> {
    let value = HeaderValue::from_str(text);
    let mut value =
        value.map_err(|_| anyhow!("{what} has a character that a header can't have"))?;
    value.set_sensitive(true);
    Ok(value)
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
        let url = hash(self.url.as_str());
        match &self.sending {
            Sending::Put(encoding) => format!("http put {url:016x} {}", encoding.target()),
            Sending::Post { .. } => format!("http post {url:016x}"),
        }
    }

    fn file(&self) -> Option<&str> {
        self.file.as_deref()
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            let requests = Requests::new(self, rows.version)?;
            match &self.sending {
                Sending::Put(encoding) => Ok(Written {
                    rows: put(&requests, encoding, rows.all).await?,
                    replaced: true,
                }),
                Sending::Post { batch_rows } => {
                    let replaced = rows.changed.is_none();
                    let rows = rows.changed.unwrap_or(rows.all);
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
    let path = folder.0.join("rows");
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
    fn new(endpoint: &'a Endpoint, version: Option<&str>) -> Result<Self> {
        // No redirects: the token must go to the address in the settings and nowhere else.
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .map_err(|_| anyhow!("could not set up an HTTPS client"))?;
        // A view has no output, so each of its publishes is another one.
        let version = match version {
            Some(version) => version.to_string(),
            None => format!("{:?}", SystemTime::now().duration_since(UNIX_EPOCH)?),
        };
        Ok(Self {
            endpoint,
            client,
            version: hash((version, endpoint.url.as_str())),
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

    /// Only 2xx is a success. 429 and 503 ask to come later, so the request is sent again; any
    /// other answer would be the same a second later, and is left to the next run.
    async fn send(&self, request: &Request<'_>) -> Result<()> {
        let mut delay = FIRST_RETRY_DELAY;
        let mut retried = 0;
        loop {
            let response = self.try_once(request).await?;
            let status = response.status();
            if status.is_success() {
                if response.content_length().is_some_and(|n| n <= SMALL_ANSWER) {
                    // The rows have arrived, whatever becomes of the rest of the answer.
                    let _ = response.bytes().await;
                }
                return Ok(());
            }
            let busy = [
                StatusCode::TOO_MANY_REQUESTS,
                StatusCode::SERVICE_UNAVAILABLE,
            ];
            if !busy.contains(&status) {
                bail!("{}", refusal(status));
            }
            if retried == RETRIES {
                bail!("the server answered HTTP {status}, also after {RETRIES} more tries");
            }
            let wait = retry_after(&response).unwrap_or(delay);
            if wait > LONGEST_RETRY_DELAY {
                bail!(
                    "the server answered HTTP {status} and asks to wait {} seconds; a later run \
                     tries again",
                    wait.as_secs()
                );
            }
            tokio::time::sleep(wait).await;
            delay *= 2;
            retried += 1;
        }
    }

    async fn try_once(&self, request: &Request<'_>) -> Result<Response> {
        let (body, length) = request.content.body().await?;
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(request.media_type));
        headers.insert(CONTENT_LENGTH, HeaderValue::from(length));
        headers.insert(IDEMPOTENCY_KEY, HeaderValue::from_str(&request.key)?);
        for (name, value) in &self.endpoint.headers {
            headers.insert(name, value.clone());
        }
        self.client
            .request(request.method.clone(), self.endpoint.url.clone())
            .headers(headers)
            .timeout(ANSWER_TIMEOUT + Duration::from_secs(length / SLOWEST))
            .body(body)
            .send()
            .await
            .map_err(|e| {
                anyhow!(match () {
                    () if e.is_connect() => "could not connect to the server",
                    () if e.is_timeout() => "the server took too long to answer",
                    () => "the connection to the server broke before it answered",
                })
            })
    }
}

/// The seconds of a `Retry-After`. It can be a date as well, which few servers send.
fn retry_after(response: &Response) -> Option<Duration> {
    let text = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
    text.trim().parse().ok().map(Duration::from_secs)
}

fn refusal(status: StatusCode) -> String {
    let hint = match status.as_u16() {
        300..=399 => ", a redirect, which pqflow doesn't follow; set url to where it leads",
        401 | 403 => "; check token or headers",
        _ => "",
    };
    format!("the server answered HTTP {status}{hint}")
}

/// How many folders this process made: two can be made in one tick of the clock.
static FOLDERS: AtomicU64 = AtomicU64::new(0);

/// A new folder that only this user can read, removed on drop.
struct PrivateFolder(PathBuf);

impl PrivateFolder {
    fn new() -> Result<Self> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let count = FOLDERS.fetch_add(1, Ordering::Relaxed);
        let name = format!("pqflow-http-{}-{now}-{count}", std::process::id());
        let path = std::env::temp_dir().join(name);
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        // Fails when the folder is there, so nobody else can have made it.
        let created = builder.create(&path);
        created.with_context(|| format!("creating the temporary folder {}", path.display()))?;
        Ok(Self(path))
    }
}

impl Drop for PrivateFolder {
    fn drop(&mut self) {
        // Drop can't fail, and the publish is done or has its own error.
        let _ = std::fs::remove_dir_all(&self.0);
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
