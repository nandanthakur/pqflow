//! A server can take a request and still refuse some of its rows. It says so in an answer whose
//! status is a success: with 207, by which each part has a result of its own, or with a list of
//! errors in any other. `errors` names the place of that list.
//!
//! What the server wrote is shown, as nothing else says which rows it refused. It can repeat
//! what it was sent, so the secrets that pqflow knows are taken out first.
//!
//! Tests: `tests/it/publish_http_refused.rs`.

use crate::project::connector::Settings;
use anyhow::{anyhow, bail, Context, Result};
use reqwest::{Response, StatusCode};
use serde_json::Value;

/// A longer answer is not searched for errors.
const LARGEST_ANSWER: usize = 16 * 1024 * 1024;
const SHOWN_CHARACTERS: usize = 300;
/// A shorter word is in too many texts to be taken out of them.
const SHORTEST_SECRET: usize = 4;

/// Where an answer lists what was refused: a JSON pointer (RFC 6901), such as `/errors`.
pub(super) struct Errors(String);

impl Errors {
    pub(super) fn parse(settings: &Settings) -> Result<Option<Self>> {
        let Some(place) = settings.optional_text("errors")? else {
            return Ok(None);
        };
        if !place.starts_with('/') {
            bail!("errors must be a JSON pointer, such as \"/errors\" or \"/result/failed\"");
        }
        Ok(Some(Self(place.to_string())))
    }
}

/// Whether `check` has to see the answer.
pub(super) fn can_refuse(status: StatusCode, errors: Option<&Errors>) -> bool {
    status == StatusCode::MULTI_STATUS || errors.is_some()
}

/// Fails if `response`, a 2xx, says that rows were refused. `secrets` aren't shown.
pub(super) async fn check(
    response: Response,
    errors: Option<&Errors>,
    secrets: &[String],
) -> Result<()> {
    let status = response.status();
    let answer = read(response).await?;
    let shown = |text: &str| shown(text, secrets);
    let text = String::from_utf8_lossy(&answer);
    let is_multi = status == StatusCode::MULTI_STATUS;
    let refused = |hint: &str| {
        let answer = shown(&text);
        anyhow!("the server answered HTTP {status}, so it may have refused rows{hint}: {answer}")
    };
    let Some(Errors(place)) = errors else {
        return Err(refused(
            " (set errors to where its answer lists them, if it does)",
        ));
    };
    if text.trim().is_empty() && !is_multi {
        return Ok(());
    }
    let json: Value = match serde_json::from_slice(&answer) {
        Ok(json) => json,
        Err(_) if is_multi => return Err(refused(", and its answer is not JSON")),
        Err(_) => bail!("the server's answer is not JSON, so errors can't be looked up in it"),
    };
    // Many servers leave out an empty list.
    match json.pointer(place).filter(|found| !is_nothing(found)) {
        None => Ok(()),
        Some(found) => {
            let found = shown(&found.to_string());
            bail!("the server refused rows, by {place} in its answer: {found}")
        }
    }
}

async fn read(mut response: Response) -> Result<Vec<u8>> {
    let mut answer = Vec::new();
    loop {
        let part = response.chunk().await.ok();
        let part = part.context("the connection broke during the server's answer")?;
        let Some(part) = part else {
            return Ok(answer);
        };
        answer.extend_from_slice(&part);
        if answer.len() > LARGEST_ANSWER {
            bail!("the server's answer is too long to look for refused rows in it");
        }
    }
}

/// Of a list of errors, or of a number or a flag that says whether there are any.
fn is_nothing(found: &Value) -> bool {
    match found {
        Value::Null => true,
        Value::Bool(is_some) => !is_some,
        Value::Number(count) => count.as_f64() == Some(0.0),
        Value::String(text) => text.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
    }
}

/// The start of `text` on one line, without `secrets`.
fn shown(text: &str, secrets: &[String]) -> String {
    let mut text = text.to_string();
    for secret in secrets {
        text = text.replace(secret, "***");
    }
    let is_space = |c: char| c.is_whitespace() || c.is_control();
    let words: Vec<&str> = text.split(is_space).filter(|w| !w.is_empty()).collect();
    let line = words.join(" ");
    match line.char_indices().nth(SHOWN_CHARACTERS) {
        Some((end, _)) => format!("{}...", &line[..end]),
        None if line.is_empty() => "(an empty answer)".to_string(),
        None => line,
    }
}

/// The parts of `texts` that a server could repeat, the longest first: one can have another.
pub(super) fn secrets_in(texts: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut secrets = Vec::new();
    for text in texts {
        let words = text.split_whitespace().filter(|word| *word != "Bearer");
        let words = words.chain([text.as_str()]);
        secrets.extend(
            words
                .filter(|w| w.len() >= SHORTEST_SECRET)
                .map(str::to_string),
        );
    }
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets.dedup();
    secrets
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_secret_is_taken_out_whole_and_by_its_words() {
        let secrets = secrets_in(["key hunter2".to_string(), "hunter2-long".to_string()]);
        let text = "key hunter2, hunter2, hunter2-long, key, \u{1b}ok";
        assert_eq!(shown(text, &secrets), "***, ***, ***, key, ok");
    }
}
