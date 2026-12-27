//! What the text of a database connection gives away: a URL, or `key=value;` pairs.

/// Whether a `connection` as written in pqflow.toml, before `${NAME}` is
/// expanded, spells out a password.
pub(crate) fn has_written_password(raw: &str) -> bool {
    let mut text = String::new();
    let mut rest = raw;
    while let Some((before, after)) = rest.split_once("${") {
        text.push_str(before);
        let (inner, tail) = after.split_once('}').unwrap_or((after, ""));
        if let Some((_, default)) = inner.split_once(":-") {
            text.push_str(default);
        }
        rest = tail;
    }
    text.push_str(rest);
    let Some((_, rest)) = text.split_once("://") else {
        return has_password(&text);
    };
    rest.rsplit_once('@')
        .and_then(|(login, _)| login.split_once(':'))
        .is_some_and(|(_, password)| !password.is_empty())
}

/// The `key=value;` pairs, whose values may be in braces, where `}}` is a `}`.
pub(crate) fn attributes(text: &str) -> Option<Vec<(&str, String)>> {
    let mut attributes = Vec::new();
    let mut rest = text.trim_start_matches([';', ' ']);
    while !rest.is_empty() {
        let (key, after) = rest.split_once('=')?;
        let key = key.trim();
        if key.is_empty() || key.contains([';', '{', '}', '/', '\0']) {
            return None;
        }
        let after = after.trim_start();
        let mut value = String::new();
        if let Some(mut quoted) = after.strip_prefix('{') {
            loop {
                let (part, tail) = quoted.split_once('}')?;
                value.push_str(part);
                match tail.strip_prefix('}') {
                    Some(tail) => {
                        value.push('}');
                        quoted = tail;
                    }
                    None => {
                        rest = tail.trim_start();
                        break;
                    }
                }
            }
            if !(rest.is_empty() || rest.starts_with(';')) {
                return None;
            }
        } else {
            let end = after.find(';').unwrap_or(after.len());
            value.push_str(after[..end].trim_end());
            rest = &after[end..];
        }
        attributes.push((key, value));
        rest = rest.trim_start_matches([';', ' ']);
    }
    (!attributes.is_empty()).then_some(attributes)
}

/// Whether a key holds something to hide. Every driver names its keys itself.
pub(crate) fn is_secret(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    ["pwd", "pass", "secret", "token", "key"]
        .iter()
        .any(|word| key.contains(word))
}

/// Whether a connection string spells out a password.
fn has_password(connection: &str) -> bool {
    attributes(connection).is_some_and(|attributes| {
        attributes
            .iter()
            .any(|(key, value)| is_secret(key) && !value.is_empty())
    })
}

/// `text`, the error of a client or a server, with nothing of a login in it. Empty passwords and
/// an empty user are none.
/// Masking a password would show where it matched, so a text that contains it is dropped whole.
pub fn without_login<'a>(
    text: &str,
    user: &str,
    passwords: impl IntoIterator<Item = &'a str>,
) -> String {
    let mut passwords = passwords.into_iter().filter(|p| !p.is_empty());
    if passwords.any(|p| text.contains(p)) {
        return "the database reported an error; it is not shown because its text contains \
                the password"
            .into();
    }
    if user.is_empty() {
        return text.to_string();
    }
    [format!("'{user}'"), format!("\"{user}\"")]
        .iter()
        .fold(text.to_string(), |text, user| text.replace(user, "(user)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_a_password_written_in_the_file() {
        for raw in [
            "postgres://u:pw@h/d",
            "postgres://${U}:pw@h/d",
            "postgres://u:${PW:-dev}@h/d",
            "${URL:-postgres://u:pw@h/d}",
            "Driver={X};UID=u;PWD=pw",
            "DSN=shop;Password=${PW:-dev}",
        ] {
            assert!(has_written_password(raw), "{raw}");
        }
        for raw in [
            "${URL}",
            "postgres://u:${PW}@h/d",
            "postgres://${U:-bob}@h/d",
            "postgres://u@h:5432/d",
            "data/shop.db",
            "Driver={X};UID=u;PWD=${PW}",
        ] {
            assert!(!has_written_password(raw), "{raw}");
        }
    }

    #[test]
    fn finds_a_password_under_any_of_its_names() {
        for text in ["Driver=x;PWD=pw", "DSN=x;Password={p}", "DSN=x;AuthToken=t"] {
            assert!(has_password(text), "{text}");
        }
        for text in ["Driver=x;PWD=;UID=bob", "DSN=x", "data/shop.db"] {
            assert!(!has_password(text), "{text}");
        }
    }
}
