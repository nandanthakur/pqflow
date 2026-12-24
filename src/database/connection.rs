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
    /// `http(s)://[user:password@]host[:port]`, with no database. `http` is `sslmode`
    /// `disable`, for this machine only.
    pub(super) web: bool,
    /// `host[:port],host[:port]`, a login only if the servers ask for one, and `datacenter`.
    pub(super) cluster: bool,
}

/// Never printed: `Debug` hides every field.
#[derive(Clone, PartialEq, Eq)]
pub struct Connection {
    pub host: String,
    pub port: u16,
    /// The rest of a cluster's hosts.
    pub more_hosts: Vec<(String, u16)>,
    /// Empty for no login.
    pub user: String,
    pub password: Option<String>,
    /// Empty for a server whose URL has none.
    pub database: String,
    pub sslmode: Option<String>,
    pub sslrootcert: Option<String>,
    pub datacenter: Option<String>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Connection(hidden)")
    }
}

/// A connection only its type can read. Never printed.
#[derive(Clone, PartialEq, Eq)]
pub struct RawConnection(pub String);

impl fmt::Debug for RawConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RawConnection(hidden)")
    }
}

impl Connection {
    /// Parses `<scheme>://user[:password]@host[:port]/database[?sslmode=..&sslrootcert=..]`.
    /// The error never quotes the URL.
    pub(crate) fn parse(form: &ServerUrl, url: &str) -> Result<Self, String> {
        let shape = || {
            format!(
                "connection must look like {}://user:password@host:{}{}",
                form.schemes[0],
                form.default_port,
                if form.web { "" } else { "/database" }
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
        let (authority, database) = match rest.split_once('/') {
            Some((authority, "")) if form.web => (authority, None),
            None if form.web => (rest, None),
            Some((authority, database)) if !form.web => (authority, Some(database)),
            _ => return Err(hint()),
        };
        let (login, address) = match authority.split_once('@') {
            Some((login, address)) => (Some(login), address),
            None if form.web || form.cluster => (None, authority),
            None => return Err(hint()),
        };
        if address.contains('@') || database.is_some_and(|d| d.contains(['/', '@', '#'])) {
            return Err(hint());
        }
        let (user, password) = match login.map(|login| login.split_once(':').ok_or(login)) {
            Some(Ok((user, password))) => (Some(user), Some(password)),
            Some(Err(user)) => (Some(user), None),
            None => (None, None),
        };
        let (address, more) = match address.split_once(',') {
            Some((address, more)) if form.cluster => (address, Some(more)),
            _ => (address, None),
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
        let host_and_port = |address| {
            let (host, port) = split_address(address).ok_or_else(hint)?;
            let port = match port {
                None if scheme == "http" => 80,
                None => form.default_port,
                Some(port) => port
                    .parse()
                    .map_err(|_| "connection has a port that is not a number".to_string())?,
            };
            Ok::<_, String>((part(host, "host")?, port))
        };
        let (host, port) = host_and_port(address)?;
        let more_hosts = more.iter().flat_map(|more| more.split(','));
        let mut connection = Self {
            host,
            port,
            more_hosts: more_hosts.map(host_and_port).collect::<Result<_, _>>()?,
            user: user.map_or(Ok(String::new()), |user| part(user, "user"))?,
            password: match password {
                None | Some("") => None,
                Some(password) => Some(part(password, "password")?),
            },
            database: database.map_or(Ok(String::new()), |d| part(d, "database name"))?,
            sslmode: None,
            sslrootcert: None,
            datacenter: None,
        };
        if scheme == "http" {
            let host = &connection.host;
            if !(host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1") {
                return Err(
                    "connection uses http://, which is only for localhost and 127.0.0.1; use \
                     https://"
                        .into(),
                );
            }
            connection.sslmode = Some("disable".into());
        }
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            match key {
                "sslmode" if !form.ssl_modes.is_empty() => {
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
                "datacenter" if form.cluster => {
                    connection.datacenter = Some(part(value, "datacenter")?)
                }
                // Not quoted: it may be the tail of a password with a raw `?`.
                _ => {
                    let read = match (form.ssl_modes, form.root_cert) {
                        _ if form.cluster => "sslmode, sslrootcert and datacenter are",
                        ([], _) => "sslrootcert is",
                        (_, true) => "sslmode and sslrootcert are",
                        (_, false) => "sslmode is",
                    };
                    return Err(format!(
                        "connection has an unsupported option after ?; only {read} read"
                    ));
                }
            }
        }
        if scheme == "http" && connection.sslrootcert.is_some() {
            return Err("connection has an sslrootcert, which needs https://".into());
        }
        Ok(connection)
    }

    #[cfg_attr(not(feature = "cassandra"), allow(dead_code))]
    pub(super) fn hosts(&self) -> impl Iterator<Item = &str> {
        let more = self.more_hosts.iter().map(|(host, _)| host.as_str());
        std::iter::once(self.host.as_str()).chain(more)
    }

    /// Every host's `host:port`.
    #[cfg_attr(not(feature = "cassandra"), allow(dead_code))]
    pub(super) fn addresses(&self) -> Vec<String> {
        let more = self.more_hosts.iter().map(|(h, p)| address(h, *p));
        std::iter::once(self.address()).chain(more).collect()
    }

    /// `host:port` as a URL has it.
    #[cfg_attr(
        not(any(feature = "clickhouse", feature = "flight_sql", feature = "cassandra")),
        allow(dead_code)
    )]
    pub(super) fn address(&self) -> String {
        address(&self.host, self.port)
    }

    /// `text` with nothing of the login in it.
    #[cfg_attr(
        not(any(feature = "database-table", feature = "cassandra")),
        allow(dead_code)
    )]
    pub fn clean(&self, text: &str) -> String {
        without_login(text, &self.user, self.password.as_deref())
    }

    /// `clean`, with advice when the error is about certificates.
    #[cfg_attr(not(feature = "database-table"), allow(dead_code))]
    pub fn explain(&self, error: &str) -> String {
        let mut text = self.clean(error);
        if ["TLS", "certificate", "SSL"]
            .iter()
            .any(|word| error.contains(word))
        {
            text.push_str(
                "\nThe server's certificate is checked unless the connection says otherwise: add \
             ?sslrootcert=/path/to/ca.pem for a private authority, or see sslmode in docs/sources.md",
            );
        }
        text
    }
}

#[cfg_attr(
    not(any(feature = "clickhouse", feature = "flight_sql", feature = "cassandra")),
    allow(dead_code)
)]
fn address(host: &str, port: u16) -> String {
    match host.contains(':') {
        true => format!("[{host}]:{port}"),
        false => format!("{host}:{port}"),
    }
}

/// `text` with nothing of a login in it; empty passwords and an empty user are none.
/// Masking a password would show where it matched, so a text that contains it is dropped whole.
#[cfg_attr(not(feature = "database-scan"), allow(dead_code))]
pub(super) fn without_login<'a>(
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
        return super::odbc::has_password(&text);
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
    fn a_cluster_has_several_hosts_and_maybe_a_login() {
        let cluster = |url: &str| Connection::parse(&crate::database::cassandra::URL, url);
        let c = cluster("cassandra://bob:p%2Cw@a,b:9043,[::1]:9044/shop?datacenter=eu%20west");
        let c = c.unwrap();
        assert_eq!((c.host.as_str(), c.port), ("a", 9042));
        assert_eq!(c.more_hosts, [("b".into(), 9043), ("::1".into(), 9044)]);
        assert_eq!(c.password.as_deref(), Some("p,w"));
        assert_eq!(c.datacenter.as_deref(), Some("eu west"));
        let c = cluster("cassandra://a/shop").unwrap();
        assert_eq!((c.user.as_str(), c.more_hosts.len()), ("", 0));
        for url in [
            "cassandra://bob:hunter2@a,/shop",
            "cassandra://bob:hunter2@,a/shop",
            "cassandra://bob:hunter2@a,b:x/shop",
            "cassandra://bob:hunter2@a,b",
            "cassandra://bob:hunter2/x@a/shop",
            "cassandra://bob:hunter2@a/shop?datacenter=",
            "cassandra://bob:hunter2@a/shop?dc=hunter2",
        ] {
            let e = cluster(url).expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
        }
        assert!(postgres("postgres://u@a/d?datacenter=x").is_err());
    }

    #[test]
    fn a_web_server_needs_no_login_and_http_is_for_this_machine() {
        let web = |url: &str| Connection::parse(&crate::database::flight_sql::URL, url);
        let c = web("https://bob:hunter2@h?sslrootcert=ca.pem").unwrap();
        assert_eq!((c.user.as_str(), c.port, c.sslmode), ("bob", 443, None));
        assert_eq!(c.sslrootcert.as_deref(), Some("ca.pem"));
        let c = web("http://localhost:32010/").unwrap();
        assert_eq!((c.user.as_str(), c.port), ("", 32010));
        assert_eq!(c.sslmode.as_deref(), Some("disable"));
        assert_eq!(c.clean("a '' b"), "a '' b");
        for url in [
            "http://bob:hunter2@db.example",
            "http://bob:hunter2@[::1]:80",
            "https://bob:hunter2@h/db",
            "https://bob:hunter2/x@h",
            "https://:hunter2@h",
            "https://bob:hunter2@h?sslmode=disable",
            "http://bob:hunter2@localhost?sslrootcert=ca.pem",
            "flight_sql://bob:hunter2@h",
        ] {
            let e = web(url).expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
        }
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
}
