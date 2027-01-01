//! What a web address (`https://`, or `http://` for this machine only) may be
//! as a source, and as a destination. The one place that decides it; messages never
//! print the URL when it may carry credentials.
//!
//! What a model is sent to, or a web API that is asked for rows, is an `address`. Everywhere else a web address is a remote `Location` that can only be asked for
//! its one file, with an HTTP store per host. The server may change the file without
//! a trace, so a model that reads one is never skipped, and unit tests never fetch
//! one.

use reqwest::Url;

/// True for text that starts with `http://` or `https://`, in any case.
pub fn is_web(text: &str) -> bool {
    let lower = |n: usize| text.get(..n).map(str::to_ascii_lowercase);
    lower(8).as_deref() == Some("https://") || lower(7).as_deref() == Some("http://")
}

/// Check a web URL as written in pqflow.toml. The error continues a sentence
/// that names the source or setting.
pub fn validate(url: &str) -> Result<(), String> {
    let (scheme, rest) = url.split_once("://").ok_or("not a web address")?;
    let (authority, path) = match rest.find(['/', '?', '#']) {
        Some(at) => rest.split_at(at),
        None => (rest, ""),
    };
    if authority.contains('@') {
        return Err("has credentials in its URL; remove them \
                    (pqflow never sends credentials to a web source)"
            .into());
    }
    if authority.is_empty() {
        return Err("has no host in its URL".into());
    }
    let host = match authority.rsplit_once(':') {
        Some((host, port)) if !port.contains(']') => host,
        _ => authority,
    };
    check_scheme(scheme, host)?;
    if path.contains(['?', '#']) {
        return Err(
            "has a query string or fragment in its URL; a web source is one \
                    file at a plain address"
                .into(),
        );
    }
    if path.is_empty() || path.ends_with('/') {
        return Err(
            "needs the address of one file: a web server can't be asked \
                    for a folder, and the file name tells pqflow its format"
                .into(),
        );
    }
    Ok(())
}

/// Whether plain http to `host` stays on this computer.
pub(crate) fn is_local(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1"
}

fn check_scheme(scheme: &str, host: &str) -> Result<(), String> {
    if scheme.eq_ignore_ascii_case("http") && !is_local(host) {
        return Err(
            "uses plain http://, which is allowed only for localhost and \
                    127.0.0.1; use https://"
                .into(),
        );
    }
    Ok(())
}

/// The address that a model is sent to, or that an API answers at. It can have a query, which some services tell their
/// callers apart by. The error continues a sentence that names the setting, and never has the
/// URL: any part of it but the host can be a secret.
///
/// Checked as parsed by what sends the request, so that both see the same host.
pub(crate) fn address(text: &str) -> Result<Url, String> {
    if !is_web(text) {
        return Err("must start with https://".into());
    }
    let url = Url::parse(text).map_err(|_| "is not a web address")?;
    check_scheme(url.scheme(), url.host_str().ok_or("has no host")?)?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("has credentials in it; use token or headers".into());
    }
    if url.fragment().is_some() {
        return Err("has a #, and a server never gets what follows it".into());
    }
    Ok(url)
}

/// `output_dir` can't be a web address; the URL is never printed.
pub fn refuse_output_dir(text: &str) -> Result<(), String> {
    if is_web(text) {
        return Err("output_dir can't be an http:// or https:// address: \
                    web addresses are read-only"
            .into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_files_and_local_http() {
        for url in [
            "https://example.com/a/b.parquet",
            "http://localhost:80/x.csv",
            "HTTP://LocalHost/x.csv",
            "http://127.0.0.1:8080/x",
        ] {
            assert_eq!(validate(url), Ok(()), "{url}");
        }
    }

    #[test]
    fn refuses_the_rest_without_printing_credentials() {
        for url in [
            "https://user:secret@host/x.parquet",
            "http://example.com/x.parquet",
            "https://host/x.parquet?a=1",
            "https://host/x.parquet#top",
            "https://host/dir/",
            "https://host",
            "https:///x.parquet",
            "https://host?a=1",
        ] {
            let err = validate(url).unwrap_err();
            assert!(!err.contains("secret") && !err.contains("host/"), "{err}");
        }
    }

    #[test]
    fn a_destination_is_an_https_address_that_can_have_a_query() {
        for (text, origin) in [
            ("https://Example.com/a/b.csv", "https://example.com"),
            ("https://example.com?key=1", "https://example.com"),
            ("http://localhost:80/x", "http://localhost"),
            ("http://127.0.0.1:8080/x/", "http://127.0.0.1:8080"),
        ] {
            let url = address(text).unwrap();
            assert_eq!(url.origin().ascii_serialization(), origin, "{text}");
        }
    }

    #[test]
    fn other_destinations_are_refused_without_printing_them() {
        for text in [
            "https://user:secret@host/x",
            "https://secret@host/x",
            "http://example.com/secret",
            "http://localhost.example.com/secret",
            "http://[::1]/secret",
            "https://host/secret#top",
            "https:///",
            "ftp://host/secret",
            "secret",
            "",
        ] {
            let error = address(text).unwrap_err();
            assert!(!error.contains("secret"), "{error}");
        }
    }
}
