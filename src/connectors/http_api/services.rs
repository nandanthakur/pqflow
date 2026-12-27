//! `service`: what is the same for every address of a well-known web API, so that a project says
//! only which one it reads. Each service is a file of settings in `services/`, read by the same
//! code as the settings of a project, which win over it.
//!
//! A file has one key that a project hasn't: `query`, the parameters that a `GET` gets where
//! `path` doesn't have them, for the size of a page.

use crate::project::connector::Settings;
use crate::storage::web;
use anyhow::{anyhow, bail, Context, Result};
use reqwest::Url;

const SERVICES: [(&str, &str); 5] = [
    ("github", include_str!("services/github.toml")),
    ("hubspot", include_str!("services/hubspot.toml")),
    ("jira", include_str!("services/jira.toml")),
    ("notion", include_str!("services/notion.toml")),
    ("stripe", include_str!("services/stripe.toml")),
];

/// `settings` with those of their `service` added, and the address that they read.
pub(super) fn with_service(settings: &Settings) -> Result<(Settings, Url)> {
    let Some(name) = settings.optional_text("service")? else {
        if settings.value("path").is_some() {
            bail!("path needs a service; without one, url is the whole address");
        }
        let url = web::address(settings.text("url")?).map_err(|e| anyhow!("url {e}"))?;
        return Ok((settings.with(settings.table().clone()), url));
    };
    let mut service = preset(name)?;
    let query = service.remove("query");
    let own_headers = service.remove("headers");
    let mut table = settings.table().clone();
    for (key, value) in service {
        table.entry(key).or_insert(value);
    }
    if let Some(toml::Value::Table(own)) = own_headers {
        add_headers(&mut table, own);
    }
    let settings = settings.with(table);
    let mut url = address(&settings)?;
    let is_get = settings.optional_text("method")? != Some("post");
    if let (Some(toml::Value::Table(query)), true) = (query, is_get) {
        add_query(&mut url, &query);
    }
    Ok((settings, url))
}

fn preset(name: &str) -> Result<toml::Table> {
    let found = SERVICES.iter().find(|(service, _)| *service == name);
    let (_, text) = found.with_context(|| {
        let names = SERVICES.map(|(service, _)| service).join(", ");
        format!("service must be one of {names}; any other needs a url and its own settings")
    })?;
    text.parse().context("a service of pqflow is not valid")
}

/// Adds each header that `table` doesn't set, in whatever case.
fn add_headers(table: &mut toml::Table, own: toml::Table) {
    let headers = table
        .entry("headers")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    // Anything but a table is refused where the headers are read.
    let toml::Value::Table(headers) = headers else {
        return;
    };
    for (name, value) in own {
        if !headers.keys().any(|set| set.eq_ignore_ascii_case(&name)) {
            headers.insert(name, value);
        }
    }
}

fn address(settings: &Settings) -> Result<Url> {
    let base = settings.text("url")?;
    let path = settings.text("path")?;
    // Without the slash it could change the name of the server, which gets the login.
    if !path.starts_with('/') {
        bail!("path must start with a /");
    }
    let base_url = web::address(base).map_err(|e| anyhow!("url {e}"))?;
    if base_url.query().is_some() {
        bail!("url can't have a ? next to a service; it goes into path");
    }
    let address = format!("{}{path}", base.trim_end_matches('/'));
    web::address(&address).map_err(|e| anyhow!("path makes an address that {e}"))
}

fn add_query(url: &mut Url, query: &toml::Table) {
    for (name, value) in query {
        let is_set = url.query_pairs().any(|(set, _)| set == name.as_str());
        if let (Some(value), false) = (value.as_str(), is_set) {
            url.query_pairs_mut().append_pair(name, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<(Settings, Url)> {
        with_service(&Settings::from_toml("a http_api source", text)?)
    }

    #[test]
    fn a_projects_settings_win() {
        let (settings, url) = read(
            "service = \"github\"\npath = \"/repos/a/b/issues?per_page=5&state=all\"\n\
             headers = { accept = \"x\" }",
        )
        .unwrap();
        assert_eq!(
            url.as_str(),
            "https://api.github.com/repos/a/b/issues?per_page=5&state=all"
        );
        let headers = settings.value("headers").unwrap().as_table().unwrap();
        let names: Vec<_> = headers.keys().map(String::as_str).collect();
        assert_eq!(names, ["X-GitHub-Api-Version", "accept"]);

        let text = "service = \"stripe\"\npath = \"/v1/charges\"\nurl = \"https://h/proxy/\"\nrows = \"/x\"";
        let (settings, url) = read(text).unwrap();
        assert_eq!(url.as_str(), "https://h/proxy/v1/charges?limit=100");
        assert_eq!(settings.text("rows").unwrap(), "/x");
    }

    #[test]
    fn a_post_gets_no_query() {
        let text = "service = \"notion\"\nmethod = \"post\"\npath = \"/v1/data_sources/a/query\"";
        let (_, url) = read(text).unwrap();
        assert_eq!(
            url.as_str(),
            "https://api.notion.com/v1/data_sources/a/query"
        );
    }

    #[test]
    fn mistakes_are_errors_without_the_path() {
        for (text, expected) in [
            ("path = \"/hunter2\"", "path needs a service"),
            (
                "service = \"hunter2\"\npath = \"/a\"",
                "service must be one of github, hubspot, jira, notion, stripe",
            ),
            ("service = \"stripe\"", "needs a path"),
            ("service = \"jira\"\npath = \"/hunter2\"", "needs a url"),
            (
                "service = \"stripe\"\npath = \".hunter2.com/\"",
                "path must start with a /",
            ),
            (
                "service = \"stripe\"\npath = \"/a#hunter2\"",
                "path makes an address that has a #",
            ),
            (
                "service = \"jira\"\npath = \"/a\"\nurl = \"https://h?hunter2\"",
                "url can't have a ?",
            ),
        ] {
            let error = match read(text) {
                Ok(_) => panic!("no error for {text}"),
                Err(e) => format!("{e:#}"),
            };
            assert!(error.contains(expected), "{text}: {error}");
            assert!(!error.contains("hunter2"), "{text}: {error}");
        }
    }

    #[test]
    fn every_file_of_a_service_is_known() {
        let folder = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/connectors/http_api/services"
        );
        let mut files: Vec<_> = std::fs::read_dir(folder)
            .unwrap()
            .map(|file| file.unwrap().path())
            .map(|file| file.file_stem().unwrap().to_str().unwrap().to_string())
            .collect();
        files.sort();
        assert_eq!(files, SERVICES.map(|(service, _)| service));
    }
}
