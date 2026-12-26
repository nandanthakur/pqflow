// Copyright (2021) QP Hou
//
// Adapted from ROAPI, `columnq/src/table/google_spreadsheets.rs` at commit
// 181e9a4f6b4c9932808318431b82a8ded0f47273:
// https://github.com/roapi/roapi/blob/181e9a4f6b4c9932808318431b82a8ded0f47273/columnq/src/table/google_spreadsheets.rs
//
// Licensed under the Apache License, Version 2.0. This file was modified: it
// retries, and fails with errors that never carry a token or key.

//! Requests to the Sheets API: the login of a service account, retries and errors, for reading
//! and publishing alike.
//!
//! The requests go to [`API_BASE`], and only there does the token go. Errors from `yup-oauth2`
//! and `reqwest` are never passed on: their text can carry request details, so each becomes a
//! fixed message. The caller adds which source or model it is about.

use anyhow::{anyhow, bail, Result};
use reqwest::header::CONTENT_TYPE;
use reqwest::{Method, Response};
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

/// The Sheets API. Fixed: no config key, flag or variable changes it.
const API_BASE: &str = "https://sheets.googleapis.com";
const KEY_VARIABLE: &str = "GOOGLE_APPLICATION_CREDENTIALS";

/// What a spreadsheet is opened for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Read,
    Write,
}

impl Access {
    fn scope(self) -> &'static str {
        match self {
            Self::Read => "https://www.googleapis.com/auth/spreadsheets.readonly",
            Self::Write => "https://www.googleapis.com/auth/spreadsheets",
        }
    }

    /// What the service account must be allowed on the sheet.
    fn sharing(self) -> &'static str {
        match self {
            Self::Read => "view access is enough",
            Self::Write => "as an editor",
        }
    }

    /// Tries after the first one when the API answers 429 or 5xx, and the first delay, which
    /// doubles. Google counts requests by the minute: only a publish makes enough to reach the
    /// limit by itself, so it waits that long.
    fn retries(self) -> (u32, Duration) {
        match self {
            Self::Read => (3, Duration::from_millis(200)),
            Self::Write => (6, Duration::from_secs(1)),
        }
    }

    /// Google gives up on a request after 180 seconds.
    fn timeout(self) -> Duration {
        match self {
            Self::Read => Duration::from_secs(60),
            Self::Write => Duration::from_secs(200),
        }
    }
}

/// Where the API is and how to log in, for tests only: see [`use_api`].
#[derive(Clone)]
pub struct Api {
    pub base: String,
    pub token: String,
    pub retry_delay: Duration,
}

/// Spreadsheet id -> the test API standing in for Google's. Set only from code.
static TEST_APIS: Mutex<BTreeMap<String, Api>> = Mutex::new(BTreeMap::new());

/// A testing hook, not reachable from config or the CLI: reads of the
/// spreadsheet `spreadsheet_id` go to `api.base` with the static `api.token`
/// instead of Google, with no key file. Tests use a unique id each.
pub fn use_api(spreadsheet_id: &str, api: Api) {
    TEST_APIS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(spreadsheet_id.to_string(), api);
}

fn test_api(spreadsheet_id: &str) -> Option<Api> {
    TEST_APIS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(spreadsheet_id)
        .cloned()
}

/// One spreadsheet of the API, logged in.
pub(super) struct Client {
    http: reqwest::Client,
    /// The address of the spreadsheet.
    url: String,
    token: String,
    access: Access,
    delay: Duration,
}

impl Client {
    pub(super) async fn open(spreadsheet_id: &str, access: Access) -> Result<Self> {
        let (base, token, delay) = match test_api(spreadsheet_id) {
            Some(api) => (api.base, api.token, api.retry_delay),
            None => (
                API_BASE.to_string(),
                fetch_token(access).await?,
                access.retries().1,
            ),
        };
        // No redirects: the token must go to the API's address and nowhere else.
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(access.timeout())
            .build()
            .map_err(|_| anyhow!("could not set up an HTTPS client"))?;
        Ok(Self {
            http,
            url: format!("{base}/v4/spreadsheets/{spreadsheet_id}"),
            token,
            access,
            delay,
        })
    }

    /// GET what is at `path`, which starts after the spreadsheet's id.
    pub(super) async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self.request(Method::GET, path, None).await?;
        response
            .json()
            .await
            .map_err(|_| anyhow!("the Google Sheets API sent a reply pqflow cannot read"))
    }

    /// Send JSON to `path`; the answer has nothing that is needed.
    pub(super) async fn send(&self, method: Method, path: &str, json: String) -> Result<()> {
        self.request(method, path, Some(json)).await.map(drop)
    }

    /// 429 and 5xx are tried again after a growing delay; any other failure status ends it at
    /// once. When a change was made but its answer got lost, trying again can fail: a publish
    /// that is reported as failed is repeated by the next run.
    async fn request(&self, method: Method, path: &str, json: Option<String>) -> Result<Response> {
        let (retries, _) = self.access.retries();
        let mut delay = self.delay;
        let mut attempt = 0;
        loop {
            let request = self
                .http
                .request(method.clone(), format!("{}{path}", self.url))
                .bearer_auth(&self.token);
            let request = match &json {
                Some(json) => request
                    .header(CONTENT_TYPE, "application/json")
                    .body(json.clone()),
                None => request,
            };
            let response = request.send().await.map_err(|e| {
                let why = if e.is_timeout() {
                    "timed out"
                } else if e.is_connect() {
                    "could not connect"
                } else {
                    "the request failed"
                };
                anyhow!("Google Sheets API: {why}")
            })?;
            let status = response.status();
            if status.is_success() {
                return Ok(response);
            }
            let retry = status.as_u16() == 429 || status.is_server_error();
            if !retry || attempt == retries {
                return Err(self.status_error(status.as_u16(), attempt));
            }
            tokio::time::sleep(delay).await;
            delay *= 2;
            attempt += 1;
        }
    }

    fn status_error(&self, status: u16, retried: u32) -> anyhow::Error {
        match status {
            403 => anyhow!(
                "Google refused access (HTTP 403); share the sheet with the service account's \
                 email address ({}), and check that the Google Sheets API is enabled for its \
                 project",
                self.access.sharing()
            ),
            429 | 500..=599 => {
                anyhow!("the Google Sheets API answered HTTP {status} after {retried} retries")
            }
            _ => anyhow!("the Google Sheets API answered HTTP {status}"),
        }
    }
}

/// A service account token for the scope of `access`, from the key file `GOOGLE_APPLICATION_CREDENTIALS` names.
async fn fetch_token(access: Access) -> Result<String> {
    let path = match std::env::var(KEY_VARIABLE) {
        Ok(path) if !path.trim().is_empty() => path,
        _ => bail!(
            "{KEY_VARIABLE} is not set; set it to the path of a Google \
             service account key file (JSON)"
        ),
    };
    // The messages never show the path: a mistaken value could be the key itself.
    let key = yup_oauth2::read_service_account_key(&path)
        .await
        .map_err(|_| {
            anyhow!(
                "cannot read the service account key file that {KEY_VARIABLE} \
             names; check the path and that the file is a service account key (JSON)"
            )
        })?;
    let auth = yup_oauth2::ServiceAccountAuthenticator::builder(key)
        .build()
        .await
        .map_err(|_| {
            anyhow!(
                "cannot set up the login from the service account key file \
                 that {KEY_VARIABLE} names; check that it is a complete service account key"
            )
        })?;
    let token = auth.token(&[access.scope()]).await.map_err(|_| {
        anyhow!(
            "Google gave no access token for the service account; check \
             the key file that {KEY_VARIABLE} names and that the Google Sheets API is \
             enabled for its project"
        )
    })?;
    token
        .token()
        .map(str::to_string)
        .ok_or_else(|| anyhow!("Google gave an empty access token"))
}
