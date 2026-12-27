//! What an error of a driver may not show: any part of `connection` and `options`. Drivers quote
//! them freely, such as the host that didn't answer, and only the driver knows which is a password.

use crate::connectors::databases::shared::connection::decode;
use crate::util::connection_text::is_secret;
use adbc_core::error::Error;
use std::collections::BTreeMap;

/// In lower case, as a driver may write a name its own way.
pub(super) struct Hidden {
    /// Texts that hide an error wherever they are in it.
    anywhere: Vec<String>,
    /// Texts that hide an error as words of their own: `shop`, but not in `workshop`.
    words: Vec<String>,
}

impl Hidden {
    /// The names in `table` are in every error already.
    pub(super) fn new(options: &BTreeMap<String, String>, table: &str) -> Self {
        let table = table.to_lowercase();
        let known: Vec<&str> = table.split('.').collect();
        let mut hidden = Self {
            anywhere: Vec::new(),
            words: Vec::new(),
        };
        for (key, value) in options {
            if is_secret(key) {
                hidden.anywhere.extend(forms(value));
                continue;
            }
            let rest = value.split_once("://").map_or(&value[..], |(_, rest)| rest);
            for part in rest.split(|c: char| "/\\@?&;:, '\"".contains(c)) {
                let (key, part) = part.split_once('=').unwrap_or(("", part));
                if is_secret(key) {
                    hidden.anywhere.extend(forms(part));
                    continue;
                }
                let telling = |word: &String| {
                    word.len() > 1
                        && !["true", "false"].contains(&&word[..])
                        && !known.contains(&&word[..])
                };
                hidden.words.extend(forms(part).filter(telling));
            }
        }
        hidden
    }

    /// The text of an error of the driver, if it gives nothing away.
    pub(super) fn error(&self, error: &Error) -> String {
        if self.is_in(&error.message) {
            return format!("the driver reported {:?}; {WHY}", error.status);
        }
        error.message.clone()
    }

    pub(super) fn clean(&self, text: &str) -> String {
        match self.is_in(text) {
            true => format!("the driver reported an error; {WHY}"),
            false => text.to_string(),
        }
    }

    fn is_in(&self, text: &str) -> bool {
        // An error that `error` has made has no text of the driver.
        if text.ends_with(WHY) {
            return false;
        }
        let text = text.to_lowercase();
        self.anywhere.iter().any(|part| text.contains(part))
            || self.words.iter().any(|word| has_word(&text, word))
    }
}

const WHY: &str = "the rest is not shown because it contains part of connection or options";

/// `text` as it is written and without its percent-encoding.
fn forms(text: &str) -> impl Iterator<Item = String> {
    let decoded = decode(text).filter(|decoded| decoded != text);
    let forms = [Some(text.to_string()), decoded];
    let forms = forms.into_iter().flatten();
    forms.filter(|t| !t.is_empty()).map(|t| t.to_lowercase())
}

fn has_word(text: &str, word: &str) -> bool {
    text.match_indices(word).any(|(at, _)| {
        let before = text[..at].chars().next_back();
        let after = text[at + word.len()..].chars().next();
        let apart = |c: Option<char>| !c.is_some_and(char::is_alphanumeric);
        apart(before) && apart(after)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hidden(options: &[(&str, &str)]) -> Hidden {
        let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        Hidden::new(&options.collect(), "public.orders")
    }

    #[test]
    fn hides_an_error_with_any_part_of_an_option() {
        let hidden = hidden(&[
            (
                "uri",
                "postgresql://bob:pq%2Fpw%40x@db.invalid:5439/orders?sslmode=disable",
            ),
            ("adbc.some.password", "a b/c"),
            ("path", "/srv/stock.db"),
            ("dsn", "host=h1 pwd=hunter2"),
        ]);
        for error in [
            "could not translate host name \"db.invalid\" to address",
            "password pq/pw@x is wrong",
            "password pq%2Fpw%40x is wrong",
            "no user BOB",
            "refused on port 5439",
            "xa b/cx",
            "cannot open /srv/other",
            "xhunter2x",
            "h1: no route",
        ] {
            let cleaned = hidden.clean(error);
            assert!(cleaned.ends_with(WHY), "{error}: {cleaned}");
            assert_eq!(hidden.clean(&cleaned), cleaned);
        }
    }

    #[test]
    fn shows_an_error_with_no_part_of_an_option() {
        let hidden = hidden(&[
            ("uri", "postgresql://bob@db.invalid/orders"),
            ("adbc.some.flag", "true"),
            ("adbc.some.size", "1"),
        ]);
        for error in [
            "LINE 1: relation \"orders\" does not exist",
            "the postgresql server said true",
            "bobsleigh: no such column",
        ] {
            assert_eq!(hidden.clean(error), error);
        }
    }
}
