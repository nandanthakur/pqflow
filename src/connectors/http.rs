//! What reading and publishing over HTTP share: the headers of a login, a client that sends
//! them to one address only, trying again when a server is busy, and a folder for what is on its
//! way.
//!
//! Any part of a URL but its origin can be a secret, and so can every header. So the errors here
//! have neither, and never the error of `reqwest`, which has the URL.

use crate::project::connector::Settings;
use anyhow::{anyhow, bail, Context, Result};
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_LENGTH, HOST, RETRY_AFTER,
    TRANSFER_ENCODING,
};
use reqwest::{redirect, Client, RequestBuilder, Response, StatusCode};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Tries after the first one when the server is busy.
const RETRIES: u32 = 3;
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
/// A server that asks for a longer wait is left to the next run.
const LONGEST_RETRY_DELAY: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long an answer may take.
pub(crate) const ANSWER_TIMEOUT: Duration = Duration::from_secs(300);

/// The headers of `token` and `headers`. Errors have their names, never their values. `own`
/// are those that the caller sets itself.
pub(crate) fn headers(settings: &Settings, own: &[HeaderName]) -> Result<HeaderMap> {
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
        if [CONTENT_LENGTH, TRANSFER_ENCODING, HOST].contains(&header) || own.contains(&header) {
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

/// `text` as the value of a header that is never shown.
pub(crate) fn secret(text: &str, what: &str) -> Result<HeaderValue> {
    let value = HeaderValue::from_str(text);
    let mut value =
        value.map_err(|_| anyhow!("{what} has a character that a header can't have"))?;
    value.set_sensitive(true);
    Ok(value)
}

/// A client that follows no redirects: a login must go to the address in the settings and
/// nowhere else.
pub(crate) fn client() -> Result<Client> {
    Client::builder()
        .redirect(redirect::Policy::none())
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|_| anyhow!("could not set up an HTTPS client"))
}

/// Send the request that `request` makes, and return the answer if it is a 2xx. While
/// `is_busy` says that the server asks to come later, it is made and sent again; any other
/// answer would be the same a second later, and is left to the next run. `login` names the
/// settings to check when the server refuses the login.
pub(crate) async fn send<F>(
    is_busy: impl Fn(StatusCode) -> bool,
    login: &str,
    request: impl Fn() -> F,
) -> Result<Response>
where
    F: Future<Output = Result<RequestBuilder>>,
{
    accepted(answer(is_busy, request).await?, login)
}

/// `response` if it is a 2xx.
pub(crate) fn accepted(response: Response, login: &str) -> Result<Response> {
    match response.status() {
        status if status.is_success() => Ok(response),
        status => Err(refused(status, login)),
    }
}

/// As `send`, but any answer of a server that isn't busy is returned.
pub(crate) async fn answer<F>(
    is_busy: impl Fn(StatusCode) -> bool,
    request: impl Fn() -> F,
) -> Result<Response>
where
    F: Future<Output = Result<RequestBuilder>>,
{
    let mut delay = FIRST_RETRY_DELAY;
    let mut retried = 0;
    loop {
        let response = request().await?.send().await.map_err(|e| failed(&e))?;
        let status = response.status();
        if status.is_success() || !is_busy(status) {
            return Ok(response);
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

fn failed(e: &reqwest::Error) -> anyhow::Error {
    anyhow!(match () {
        () if e.is_connect() => "could not connect to the server",
        () if e.is_timeout() => "the server took too long to answer",
        () => "the connection to the server broke before it answered",
    })
}

/// The seconds of a `Retry-After`. It can be a date as well, which few servers send.
fn retry_after(response: &Response) -> Option<Duration> {
    let text = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
    text.trim().parse().ok().map(Duration::from_secs)
}

pub(crate) fn refused(status: StatusCode, login: &str) -> anyhow::Error {
    let hint = match status.as_u16() {
        300..=399 => {
            ", a redirect, which pqflow doesn't follow; set url to where it leads".to_string()
        }
        401 | 403 => format!("; check {login}"),
        _ => String::new(),
    };
    anyhow!("the server answered HTTP {status}{hint}")
}

/// How many folders this process made: two can be made in one tick of the clock.
static FOLDERS: AtomicU64 = AtomicU64::new(0);

/// A new folder that only this user can read, removed on drop.
pub(crate) struct PrivateFolder(PathBuf);

impl PrivateFolder {
    pub(crate) fn new() -> Result<Self> {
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

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for PrivateFolder {
    fn drop(&mut self) {
        // Drop can't fail, and what used the folder is done or has its own error.
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
