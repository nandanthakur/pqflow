//! Google Sheet sources in `pqflow.toml`: parsing and errors, and what needs no
//! fetch. These run in the default build; the reader's tests are in `tests/google_sheets.rs`.

use crate::common::{self, TempProject};
use pqflow::connector::Place;
use pqflow::internals::config::Config;
use pqflow::internals::event::Events;
use pqflow::internals::google_sheet::SheetSource;
use pqflow::internals::{built_in, load_project, unit_tests, watch};

const URL: &str = "https://docs.google.com/spreadsheets/d/ID123/edit#gid=0";

fn project(sources: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{sources}"),
    );
    project
}

fn load(project: &TempProject, vars: &[(&str, &str)]) -> anyhow::Result<Config> {
    Config::load_with(
        project.path(),
        &built_in(),
        |name| {
            Ok(vars
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.to_string()))
        },
        &Events::default(),
    )
}

fn error(sources: &str) -> String {
    let p = project(sources);
    format!("{:#}", load(&p, &[]).expect_err("should fail"))
}

#[test]
fn a_sheet_source_loads_with_its_tab_and_expands_variables() {
    let p = project(
        "pets = { type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/${sheet_id}/edit#gid=7\", sheet = \"2026\" }\n\
         plain = \"data/plain.parquet\"\n\
         table = { path = \"data/t.csv\", has_header = false }\n",
    );
    let cfg = load(&p, &[("sheet_id", "ABC_def-1")]).unwrap();
    let url = "https://docs.google.com/spreadsheets/d/ABC_def-1/edit#gid=7";
    let pets = cfg.sources["pets"].connector().unwrap();
    assert_eq!(pets.source.place(), Place::Url(url.to_string()));
    let sheet = SheetSource::parse(url, Some("2026".into())).unwrap();
    assert_eq!((sheet.id.as_str(), sheet.gid), ("ABC_def-1", Some(7)));
    // The file sources are untouched, and a sheet is not among them.
    assert_eq!(cfg.sources["plain"].path(), Some("data/plain.parquet"));
    assert!(!cfg.sources["table"].file().unwrap().has_header);
    assert!(cfg.sources["pets"].file().is_none());
    assert!(cfg.source_names().contains("pets"));
}

#[test]
fn the_gid_comes_from_the_fragment_or_the_query() {
    let gid = |url: &str| SheetSource::parse(url, None).unwrap().gid;
    assert_eq!(
        gid("https://docs.google.com/spreadsheets/d/ID/edit#gid=12"),
        Some(12)
    );
    assert_eq!(
        gid("https://docs.google.com/spreadsheets/d/ID/edit?gid=3"),
        Some(3)
    );
    assert_eq!(
        gid("https://docs.google.com/spreadsheets/d/ID/edit?usp=sharing#gid=4"),
        Some(4)
    );
    assert_eq!(gid("https://docs.google.com/spreadsheets/d/ID/edit"), None);
    assert_eq!(gid("https://docs.google.com/spreadsheets/d/ID"), None);
}

#[test]
fn a_bad_url_names_the_source() {
    for url in [
        "https://example.com/spreadsheets/d/ID/edit",
        "http://docs.google.com/spreadsheets/d/ID/edit",
        "https://docs.google.com/spreadsheets/d/",
        "https://docs.google.com/spreadsheets/d//edit",
        "https://docs.google.com/spreadsheets/d/?gid=1",
        "https://docs.google.com/spreadsheets/d/a%2Fb/edit",
        "https://docs.google.com/spreadsheets/d/ID/edit#gid=x",
        "https://docs.google.com.evil.example/spreadsheets/d/ID",
        "docs.google.com/spreadsheets/d/ID",
    ] {
        let message = error(&format!(
            "pets = {{ type = \"google_sheet\", url = \"{url}\" }}\n"
        ));
        assert!(message.contains("source 'pets'"), "{url}: {message}");
        assert!(message.contains("url"), "{url}: {message}");
    }
}

#[test]
fn keys_that_do_not_apply_are_errors() {
    for (key, expected) in [
        ("freshness = \"24h\"", "no file age"),
        ("path = \"data/x.parquet\"", "path"),
        ("format = \"csv\"", "format"),
        ("has_header = true", "has_header"),
        ("delimiter = \";\"", "delimiter"),
        ("other = 1", "other"),
    ] {
        let message = error(&format!(
            "pets = {{ type = \"google_sheet\", url = \"{URL}\", {key} }}\n"
        ));
        assert!(message.contains("source 'pets'"), "{key}: {message}");
        assert!(message.contains(expected), "{key}: {message}");
    }
}

#[test]
fn the_type_and_url_must_be_given_right() {
    let message = error(&format!(
        "pets = {{ type = \"database\", url = \"{URL}\" }}\n"
    ));
    assert!(
        message.contains("source 'pets'") && message.contains("\"google_sheet\""),
        "{message}"
    );
    let message = error(&format!("pets = {{ type = 3, url = \"{URL}\" }}\n"));
    assert!(
        message.contains("source 'pets'") && message.contains("type must be a string"),
        "{message}"
    );
    let message = error("pets = { type = \"google_sheet\" }\n");
    assert!(
        message.contains("source 'pets'") && message.contains("needs a url"),
        "{message}"
    );
    let message = error(&format!(
        "pets = {{ type = \"google_sheet\", url = \"{URL}\", sheet = 4 }}\n"
    ));
    assert!(
        message.contains("source 'pets'") && message.contains("sheet"),
        "{message}"
    );
}

#[test]
fn an_unset_variable_in_the_url_names_the_source() {
    let message = error(
        "pets = { type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/${cfg_sheet_unset}/edit\" }\n",
    );
    assert!(
        message.contains("source 'pets' url") && message.contains("cfg_sheet_unset"),
        "{message}"
    );
}

#[test]
fn a_sheet_with_no_reader_loads() {
    let p = project(&format!(
        "pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\nevents = \"data/e.parquet\"\n"
    ));
    p.write("models/m.sql", "SELECT * FROM events");
    let (cfg, dag) = load_project(p.path()).unwrap();
    assert_eq!(cfg.sources.connectors().count(), 1);
    assert_eq!(dag.models().len(), 1);
}

#[test]
fn a_model_reading_a_sheet_sees_it_as_a_source() {
    let p = project(&format!(
        "pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n"
    ));
    p.write("models/m.sql", "SELECT * FROM pets");
    let (_, dag) = load_project(p.path()).unwrap();
    assert_eq!(dag.get("m").unwrap().sources, ["pets"]);
}

#[test]
fn a_column_check_on_a_sheet_validates() {
    let p = project(&format!(
        "pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n"
    ));
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\npets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n\
             [tests.pets]\nid = [\"not_null\"]\n"
        ),
    );
    load_project(p.path()).unwrap();
}

#[tokio::test]
async fn unit_test_rows_replace_a_sheet_with_no_fetch_and_no_credentials() {
    let p = project(&format!(
        "pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n"
    ));
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\npets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n\
             [unit_tests.doubles]\nmodel = \"doubled\"\n\
             given.pets = [{{ n = 1 }}, {{ n = 2 }}]\n\
             expect = [{{ d = 2 }}, {{ d = 4 }}]\n"
        ),
    );
    p.write("models/doubled.sql", "SELECT n * 2 AS d FROM pets");
    let (cfg, dag) = load_project(p.path()).unwrap();
    let outcomes = unit_tests::run(p.path(), &cfg, &dag).await.unwrap();
    assert_eq!(outcomes.len(), 1);
    assert!(outcomes[0].passed(), "{:?}", outcomes[0].failure);
}

#[tokio::test]
async fn watching_ignores_sheets() {
    let p = project(&format!(
        "pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\nevents = \"data/e.parquet\"\n"
    ));
    p.write("models/m.sql", "SELECT * FROM pets");
    let (cfg, dag) = load_project(p.path()).unwrap();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    std::fs::write(p.path().join("data/e.parquet"), b"x").unwrap();
    let before = watch::snapshot(p.path(), Some(&cfg));
    let watched: Vec<_> = before
        .keys()
        .map(|k| {
            k.strip_prefix(p.path())
                .unwrap()
                .to_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(watched, ["data/e.parquet", "models/m.sql", "pqflow.toml"]);
    // A change to the file source maps to no model that reads only the sheet.
    std::fs::write(p.path().join("data/e.parquet"), b"changed").unwrap();
    let after = watch::snapshot(p.path(), Some(&cfg));
    assert_eq!(
        watch::changes(p.path(), &cfg, &dag, &before, &after),
        watch::Changes::Nothing
    );
}

#[cfg(not(feature = "google-sheets"))]
mod without_the_feature {
    use super::*;
    use pqflow::internals::runner::{self, RunOptions};
    use pqflow::internals::{catalog, compile};

    fn reading_project() -> TempProject {
        let p = project(&format!(
            "pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n"
        ));
        p.write("models/m.sql", "SELECT * FROM pets");
        p
    }

    fn assert_names_the_feature(message: &str) {
        assert!(message.contains("source 'pets'"), "{message}");
        assert!(message.contains("--features google-sheets"), "{message}");
    }

    #[tokio::test]
    async fn run_names_the_source_and_the_feature() {
        let p = reading_project();
        let (cfg, dag) = load_project(p.path()).unwrap();
        let err = runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
            .await
            .unwrap_err();
        assert_names_the_feature(&format!("{err:#}"));
    }

    #[tokio::test]
    async fn query_names_the_source_and_the_feature() {
        let p = reading_project();
        let (cfg, dag) = load_project(p.path()).unwrap();
        let err = runner::query(p.path(), &cfg, &dag, "SELECT * FROM pets")
            .await
            .unwrap_err();
        assert_names_the_feature(&format!("{err:#}"));
    }

    #[tokio::test]
    async fn compile_names_the_source_and_the_feature() {
        let p = reading_project();
        let (cfg, dag) = load_project(p.path()).unwrap();
        let err = compile::compile(p.path(), &cfg, &dag, false)
            .await
            .err()
            .expect("compile fails");
        assert_names_the_feature(&format!("{err:#}"));
    }

    #[tokio::test]
    async fn catalog_gives_it_as_the_sources_reason() {
        let p = reading_project();
        let (cfg, dag) = load_project(p.path()).unwrap();
        let doc: serde_json::Value = serde_json::from_str(
            &catalog::to_json(&catalog::catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap(),
        )
        .unwrap();
        let source = &doc["sources"][0];
        assert_eq!(source["name"], "pets");
        assert_eq!(source["format"], "google_sheet");
        assert_eq!(source["location"], URL);
        assert!(source["columns"].is_null());
        assert_names_the_feature(source["reason"].as_str().unwrap());
    }
}

/// A sheet no model, check, metric or query reads is never fetched: commands
/// succeed with it listed, in the default build (where reading it would fail)
/// and with `google-sheets` (where it would need credentials).
#[tokio::test]
async fn an_unread_sheet_is_not_fetched_by_any_command() {
    use common::write_events;
    use pqflow::internals::runner::{self, RunOptions};
    use pqflow::internals::{checks, compile, metrics};

    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n\
             pets = {{ type = \"google_sheet\", url = \"{URL}\" }}\n\
             [tests.events]\nid = [\"not_null\"]\n\
             [metrics.n]\ntable = \"events\"\nexpression = \"COUNT(*)\"\n"
        ),
    );
    p.write("models/m.sql", "SELECT id FROM events");
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    let (cfg, dag) = load_project(p.path()).unwrap();
    runner::run_with(p.path(), &cfg, &dag, &RunOptions::default())
        .await
        .unwrap();
    runner::query(p.path(), &cfg, &dag, "SELECT * FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    runner::query(p.path(), &cfg, &dag, "SELECT * FROM m")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    metrics::run(p.path(), &cfg, &dag, "n", &[])
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let outcomes = checks::run(p.path(), &cfg, &dag).await.unwrap();
    assert!(outcomes.iter().all(|o| o.passed()));
    compile::compile(p.path(), &cfg, &dag, false).await.unwrap();
}
