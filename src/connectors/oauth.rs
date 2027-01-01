//! `oauth` of a web API and of publishing over HTTP: gets the token from the server that gives them out, with the client's own
//! login (`client_credentials`) or a refresh token. Nobody is at a browser during a run, so the
//! other ways to get one don't apply.
//!
//! A token is asked for by the first request of a command, and again when the API refuses it,
//! as a long read can outlast it. It is kept in memory only.
//!
//! The answer of the token server has the token in it, and a refusal may repeat what was sent,
//! so errors have the status and one of the codes that the standard (RFC 6749) defines.

use crate::connectors::http::{self, ANSWER_TIMEOUT};
use crate::project::connector::Settings;
use crate::storage::web;
use anyhow::{anyhow, bail, Context, Result};
use reqwest::header::{HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::Deserialize;
use std::future::Future;
use tokio::sync::Mutex;

const KEYS: [&str; 7] = [
    "token_url",
    "client_id",
    "client_secret",
    "refresh_token",
    "scope",
    "in",
    "params",
];

/// What pqflow sends itself, so `params` can't have it.
const OWN: [&str; 5] = [
    "grant_type",
    "client_id",
    "client_secret",
    "refresh_token",
    "scope",
];

const CODES: [&str; 6] = [
    "invalid_request",
    "invalid_client",
    "invalid_grant",
    "unauthorized_client",
    "unsupported_grant_type",
    "invalid_scope",
];

pub(crate) struct OAuth {
    token_url: Url,
    client_id: String,
    client_secret: Option<String>,
    in_header: bool,
    /// `scope` and `params`.
    params: Vec<(String, String)>,
    /// Held while a token is asked for, so that nobody asks for a second one.
    state: Mutex<State>,
}

struct State {
    token: Option<HeaderValue>,
    /// The newest one: a service can replace it with every token.
    refresh_token: Option<String>,
}

#[derive(Deserialize)]
struct Answer {
    access_token: String,
    token_type: Option<String>,
    refresh_token: Option<String>,
}

#[derive(Deserialize)]
struct Refusal {
    error: String,
}

impl OAuth {
    pub(crate) fn parse(value: &toml::Value) -> Result<Self> {
        let toml::Value::Table(table) = value else {
            bail!("oauth must be a table, got {}", value.type_str());
        };
        let settings = Settings::new("oauth".to_string(), table.clone());
        settings.only(&KEYS)?;
        let token_url = web::address(settings.text("token_url")?);
        let token_url = token_url.map_err(|e| anyhow!("token_url of oauth {e}"))?;
        let client_secret = settings.optional_text("client_secret")?;
        let refresh_token = settings.optional_text("refresh_token")?;
        if client_secret.is_none() && refresh_token.is_none() {
            bail!("oauth needs a client_secret, a refresh_token or both");
        }
        let in_header = match settings.optional_text("in")? {
            None | Some("body") => false,
            Some("header") if client_secret.is_none() => {
                bail!("in = \"header\" of oauth needs a client_secret")
            }
            Some("header") => true,
            Some(_) => bail!("in of oauth must be \"body\" or \"header\""),
        };
        let scope = settings.optional_text("scope")?;
        let scope = scope.map(|scope| ("scope".to_string(), scope.to_string()));
        let mut params: Vec<_> = scope.into_iter().collect();
        match settings.value("params") {
            None => {}
            Some(toml::Value::Table(more)) => {
                for (name, value) in more {
                    if OWN.contains(&name.as_str()) {
                        bail!("params of oauth can't have \"{name}\", which pqflow sets");
                    }
                    let toml::Value::String(value) = value else {
                        let kind = value.type_str();
                        bail!("\"{name}\" in params of oauth must be a string, got {kind}");
                    };
                    params.push((name.clone(), value.clone()));
                }
            }
            Some(other) => bail!("params of oauth must be a table, got {}", other.type_str()),
        }
        Ok(Self {
            token_url,
            client_id: settings.text("client_id")?.to_string(),
            client_secret: client_secret.map(str::to_string),
            in_header,
            params,
            state: Mutex::new(State {
                token: None,
                refresh_token: refresh_token.map(str::to_string),
            }),
        })
    }

    /// As `http::send`, with the token as the login.
    pub(crate) async fn send<F>(
        &self,
        client: &Client,
        is_busy: impl Fn(StatusCode) -> bool,
        request: impl Fn() -> F,
    ) -> Result<Response>
    where
        F: Future<Output = Result<RequestBuilder>>,
    {
        let ask = async |token: &HeaderValue| {
            let made = || async { Ok(request().await?.header(AUTHORIZATION, token.clone())) };
            http::answer(&is_busy, made).await
        };
        let token = self.token(client, None).await?;
        let mut response = ask(&token).await?;
        // It may have run out since the last request, which was then refused as a whole.
        if response.status() == StatusCode::UNAUTHORIZED {
            let token = self.token(client, Some(&token)).await?;
            response = ask(&token).await?;
        }
        http::accepted(response, "oauth")
    }

    /// What a server could repeat in an answer.
    pub(crate) async fn secrets(&self) -> Vec<String> {
        let state = self.state.lock().await;
        let token = state.token.as_ref();
        let token = token.map(|token| String::from_utf8_lossy(token.as_bytes()).into_owned());
        [
            token,
            state.refresh_token.clone(),
            self.client_secret.clone(),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    /// The value of the header `Authorization`: the one there is, unless it is `refused`.
    async fn token(&self, client: &Client, refused: Option<&HeaderValue>) -> Result<HeaderValue> {
        let mut state = self.state.lock().await;
        match &state.token {
            Some(token) if Some(token) != refused => return Ok(token.clone()),
            _ => {}
        }
        let answer = self.ask(client, state.refresh_token.as_deref()).await;
        let answer = answer.context("getting a token from the token_url of oauth")?;
        let token = http::secret(&format!("Bearer {}", answer.access_token), "the token")?;
        if answer.refresh_token.is_some() {
            state.refresh_token = answer.refresh_token;
        }
        state.token = Some(token.clone());
        Ok(token)
    }

    async fn ask(&self, client: &Client, refresh_token: Option<&str>) -> Result<Answer> {
        let is_busy = |s: StatusCode| s == StatusCode::TOO_MANY_REQUESTS || s.is_server_error();
        let made = || async {
            let mut request = client
                .post(self.token_url.clone())
                .header(ACCEPT, "application/json")
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .timeout(ANSWER_TIMEOUT)
                .body(self.form(refresh_token));
            if let (true, Some(secret)) = (self.in_header, &self.client_secret) {
                // The standard wants both encoded, as an id may have a colon.
                request = request.basic_auth(encoded(&self.client_id), Some(encoded(secret)));
            }
            Ok(request)
        };
        let response = http::answer(is_busy, made).await?;
        if !response.status().is_success() {
            return Err(refusal(response, refresh_token.is_some()).await);
        }
        let answer = response.bytes().await;
        let answer = answer.map_err(|_| anyhow!("the connection broke during the answer"))?;
        let answer: Answer = serde_json::from_slice(&answer)
            .map_err(|_| anyhow!("the answer is not JSON with an access_token"))?;
        let is_bearer = |kind: &String| kind.eq_ignore_ascii_case("bearer");
        if !answer.token_type.as_ref().is_none_or(is_bearer) {
            bail!("the token is not of the type Bearer, the only one pqflow can use");
        }
        Ok(answer)
    }

    fn form(&self, refresh_token: Option<&str>) -> String {
        let mut fields = match refresh_token {
            Some(token) => vec![("grant_type", "refresh_token"), ("refresh_token", token)],
            None => vec![("grant_type", "client_credentials")],
        };
        if !self.in_header {
            fields.push(("client_id", &self.client_id));
            let secret = self.client_secret.as_deref();
            fields.extend(secret.map(|secret| ("client_secret", secret)));
        }
        let more = self.params.iter();
        fields.extend(more.map(|(name, value)| (name.as_str(), value.as_str())));
        form_of(&fields)
    }
}

/// As the body of a form, which is written like a query.
fn form_of(fields: &[(&str, &str)]) -> String {
    let mut url = Url::parse("https://localhost").expect("a constant address");
    url.query_pairs_mut().extend_pairs(fields);
    url.query().unwrap_or_default().to_string()
}

fn encoded(text: &str) -> String {
    let field = form_of(&[("", text)]);
    field.trim_start_matches('=').to_string()
}

async fn refusal(response: Response, is_refresh: bool) -> anyhow::Error {
    let status = response.status();
    if status.is_redirection() {
        return http::refused(status, "");
    }
    // Without a code the status has to do.
    let body = response.bytes().await.unwrap_or_default();
    let code = serde_json::from_slice::<Refusal>(&body).ok();
    let code = code.and_then(|r| CODES.into_iter().find(|code| *code == r.error));
    let hint = match code {
        Some("invalid_grant") if is_refresh => {
            "the refresh_token is not valid any more. Some services replace it with every token, \
             and pqflow can't keep the new one"
        }
        Some("invalid_scope") => "check scope",
        Some("unauthorized_client" | "unsupported_grant_type") => {
            "the service doesn't let this client log in this way"
        }
        _ => "check client_id, client_secret, in and params",
    };
    let code = code.map_or(String::new(), |code| format!(" ({code})"));
    anyhow!("the server answered HTTP {status}{code}; {hint}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(rest: &str) -> Result<OAuth> {
        let text = format!("token_url = \"https://h/hunter2\"\nclient_id = \"hunter2\"\n{rest}");
        OAuth::parse(&toml::Value::Table(text.parse().unwrap()))
    }

    #[test]
    fn a_setting_that_cannot_work_is_an_error_without_its_secrets() {
        for (rest, expected) in [
            ("", "oauth needs a client_secret, a refresh_token or both"),
            ("client_secret = 5", "client_secret"),
            ("secret = \"hunter2\"", "secret"),
            (
                "refresh_token = \"hunter2\"\nin = \"header\"",
                "in = \"header\" of oauth needs a client_secret",
            ),
            (
                "client_secret = \"hunter2\"\nin = \"query\"",
                "in of oauth must be \"body\" or \"header\"",
            ),
            (
                "client_secret = \"hunter2\"\nparams = { scope = \"hunter2\" }",
                "params of oauth can't have \"scope\"",
            ),
            (
                "client_secret = \"hunter2\"\nparams = { a = 1 }",
                "\"a\" in params of oauth must be a string, got integer",
            ),
        ] {
            let error = format!("{:#}", parsed(rest).err().unwrap());
            assert!(error.contains(expected), "{rest}: {error}");
            assert!(!error.contains("hunter2"), "{rest}: {error}");
        }
        let plain = "token_url = \"http://example.com/t\"\nclient_id = \"a\"";
        let plain = OAuth::parse(&toml::Value::Table(plain.parse().unwrap()));
        let error = format!("{:#}", plain.err().unwrap());
        assert!(
            error.contains("token_url of oauth uses plain http://"),
            "{error}"
        );
    }

    #[test]
    fn a_form_and_a_login_are_encoded() {
        assert_eq!(form_of(&[("a", "x y&z"), ("b", "=")]), "a=x+y%26z&b=%3D");
        assert_eq!(encoded("=a:b"), "%3Da%3Ab");
    }
}
