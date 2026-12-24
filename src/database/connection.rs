//! The connection of a database server: a URL, parsed by hand so that
//! no error or debug output can show it.

use std::fmt;

/// What a type of server takes as its connection.
pub(crate) struct ServerUrl {
    /// The first is the one messages show.
    pub(super) schemes: &'static [&'static str],
    pub(super) default_port: u16,
    pub(super) ssl_modes: &'static [&'static str],
    /// Whether `sslrootcert` may name a certificate authority.
    pub(super) root_cert: bool,
}

/// Never printed: `Debug` hides every field.
#[derive(Clone, PartialEq, Eq)]
pub struct Connection {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Option<String>,
    pub database: String,
    pub sslmode: Option<String>,
    pub sslrootcert: Option<String>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Connection(hidden)")
    }
}

impl Connection {
    /// Parses `<scheme>://user[:password]@host[:port]/database[?sslmode=..&sslrootcert=..]`.
    /// The error never quotes the URL.
    pub(crate) fn parse(form: &ServerUrl, url: &str) -> Result<Self, String> {
        let shape = || {
            format!(
                "connection must look like {}://user:password@host:{}/database",
                form.schemes[0], form.default_port
            )
        };
        let (scheme, rest) = url.split_once("://").ok_or_else(shape)?;
        if !form.schemes.contains(&scheme) {
            return Err(shape());
        }
        let (rest, query) = match rest.split_once('?') {
            Some((rest, query)) => (rest, query),
            None => (rest, ""),
        };
        // A raw `/`, `?`, `#` or `@` in the password would end the wrong part.
        let hint = || {
            format!(
                "{}; percent-encode special characters in the user and password",
                shape()
            )
        };
        let (authority, database) = rest.split_once('/').ok_or_else(hint)?;
        let (login, address) = authority.split_once('@').ok_or_else(hint)?;
        if address.contains('@') || database.contains(['/', '@', '#']) {
            return Err(hint());
        }
        let (user, password) = match login.split_once(':') {
            Some((user, password)) => (user, Some(password)),
            None => (login, None),
        };
        let (host, port) = split_address(address).ok_or_else(hint)?;
        let port = match port {
            None => form.default_port,
            Some(port) => port
                .parse()
                .map_err(|_| "connection has a port that is not a number".to_string())?,
        };
        let part = |text: &str, what: &str| match decode(text) {
            Some(text) if text.is_empty() => Err(format!("connection has no {what}")),
            Some(text) if text.contains('\0') => Err(format!("connection has an invalid {what}")),
            Some(text) => Ok(text),
            None => Err(format!(
                "connection has a {what} with a % that is not followed by two hex digits; \
                 write a literal % as %25"
            )),
        };
        let mut connection = Self {
            host: part(host, "host")?,
            port,
            user: part(user, "user")?,
            password: match password {
                None | Some("") => None,
                Some(password) => Some(part(password, "password")?),
            },
            database: part(database, "database name")?,
            sslmode: None,
            sslrootcert: None,
        };
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            match key {
                "sslmode" => {
                    let modes = form.ssl_modes;
                    if !modes.contains(&value) {
                        return Err(format!(
                            "connection has an unsupported sslmode; use {}",
                            modes.join(", ")
                        ));
                    }
                    connection.sslmode = Some(value.to_string());
                }
                "sslrootcert" if form.root_cert => {
                    connection.sslrootcert = Some(part(value, "sslrootcert")?)
                }
                // Not quoted: it may be the tail of a password with a raw `?`.
                _ => {
                    let read = match form.root_cert {
                        true => "sslmode and sslrootcert are",
                        false => "sslmode is",
                    };
                    return Err(format!(
                        "connection has an unsupported option after ?; only {read} read"
                    ));
                }
            }
        }
        Ok(connection)
    }

    /// `text` with nothing of the login in it. Masking a password would show where
    /// it matched, so a text that contains it is dropped whole.
    #[cfg_attr(not(feature = "database-server"), allow(dead_code))]
    pub fn clean(&self, text: &str) -> String {
        if self.password.as_ref().is_some_and(|p| text.contains(p)) {
            return "the database reported an error; it is not shown because its text contains \
                    the password"
                .into();
        }
        [format!("'{}'", self.user), format!("\"{}\"", self.user)]
            .iter()
            .fold(text.to_string(), |text, user| text.replace(user, "(user)"))
    }
}

/// `host`, `host:port` or `[ipv6]:port`.
fn split_address(address: &str) -> Option<(&str, Option<&str>)> {
    if let Some(rest) = address.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        return match after {
            "" => Some((host, None)),
            _ => Some((host, Some(after.strip_prefix(':')?))),
        };
    }
    Some(match address.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (address, None),
    })
}

fn decode(text: &str) -> Option<String> {
    let mut out = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            out.push(byte);
            continue;
        }
        let digit = |b: Option<u8>| char::from(b?).to_digit(16);
        let (high, low) = (digit(bytes.next())?, digit(bytes.next())?);
        out.push((high * 16 + low) as u8);
    }
    String::from_utf8(out).ok()
}

/// Whether a `connection` as written in pqflow.toml, before `${NAME}` is
/// expanded, spells out a password.
pub fn has_written_password(raw: &str) -> bool {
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
        return false;
    };
    rest.rsplit_once('@')
        .and_then(|(login, _)| login.split_once(':'))
        .is_some_and(|(_, password)| !password.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn postgres(url: &str) -> Result<Connection, String> {
        Connection::parse(&crate::database::postgres::URL, url)
    }

    #[test]
    fn reads_every_part_and_decodes_the_login() {
        let c = postgres("postgresql://a%40b:p%2Fw%25@db.local:6543/shop?sslmode=require").unwrap();
        assert_eq!(
            (c.user.as_str(), c.password.as_deref()),
            ("a@b", Some("p/w%"))
        );
        assert_eq!((c.host.as_str(), c.port), ("db.local", 6543));
        assert_eq!(
            (c.database.as_str(), c.sslmode.as_deref()),
            ("shop", Some("require"))
        );
    }

    #[test]
    fn fills_in_the_default_port_and_accepts_ipv6_and_no_password() {
        assert_eq!(postgres("postgres://u@h/d").unwrap().port, 5432);
        assert_eq!(
            Connection::parse(&crate::database::mysql::URL, "mysql://u@h/d")
                .unwrap()
                .port,
            3306
        );
        let c = postgres("postgres://u:@[::1]:5433/d").unwrap();
        assert_eq!((c.host.as_str(), c.port, c.password), ("::1", 5433, None));
    }

    #[test]
    fn errors_never_quote_the_url() {
        for url in [
            "hunter2",
            "mysql://u:hunter2@h/d",
            "postgres://u:hunter2@h",
            "postgres://u:hunter2/x@h/d",
            "postgres://u:hunter2@x@h/d",
            "postgres://u:hunter2?x@h/d",
            "postgres://u:hunter2%zz@h/d",
            "postgres://u:hunter2@h:port/d",
            "postgres://:hunter2@h/d",
            "postgres://u:hunter2@h/",
            "postgres://u:hunter2@h/d?sslmode=hunter2",
            "postgres://u:pw@h/d?hunter2=1",
        ] {
            let e = postgres(url).expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
        }
        let c = postgres("postgres://u:hunter2@h/d").unwrap();
        assert!(!format!("{c:?}").contains("hunter2"));
    }

    #[test]
    fn clean_hides_the_login() {
        let c = postgres("postgres://bob:hunter2@h/d").unwrap();
        assert_eq!(c.clean("no role \"bob\""), "no role (user)");
        assert!(!c.clean("bad hunter2 here").contains("hunter2"));
        assert_eq!(c.clean("no such table"), "no such table");
    }

    #[test]
    fn finds_a_password_written_in_the_file() {
        for raw in [
            "postgres://u:pw@h/d",
            "postgres://${U}:pw@h/d",
            "postgres://u:${PW:-dev}@h/d",
            "${URL:-postgres://u:pw@h/d}",
        ] {
            assert!(has_written_password(raw), "{raw}");
        }
        for raw in [
            "${URL}",
            "postgres://u:${PW}@h/d",
            "postgres://${U:-bob}@h/d",
            "postgres://u@h:5432/d",
            "data/shop.db",
        ] {
            assert!(!has_written_password(raw), "{raw}");
        }
    }
}
