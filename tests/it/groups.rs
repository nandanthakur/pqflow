//! Groups of models: the setting `tags`, and the selectors `tag:` and `path:` that `run` and
//! `test` take.

use crate::common::{write_events, TempProject};
use pqflow::internals::dag::Dag;
use pqflow::internals::{load_project, ProjectFiles};
use pqflow::Selector;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

const TOML: &str = r#"output_dir = "out"
[sources]
events = "data/events.parquet"
[models.daily]
tags = ["hourly", "finance"]
[tests]
stg.id = ["not_null"]
other.id = ["not_null"]
daily.id = ["not_null"]
report.id = ["not_null"]
"#;

/// events -> stg -> daily -> report, and events -> other. `stg` and `other` are in
/// `models/staging/`, `stg` one folder deeper.
async fn project() -> TempProject {
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    p.write("pqflow.toml", TOML);
    std::fs::create_dir_all(p.path().join("models/staging/shop")).unwrap();
    p.write("models/staging/shop/stg.sql", "SELECT id FROM events");
    p.write(
        "models/staging/other.sql",
        "-- pqflow: tags=hourly\nSELECT id FROM events",
    );
    p.write("models/daily.sql", "SELECT id FROM stg");
    p.write("models/report.sql", "SELECT id FROM daily");
    p
}

fn dag(p: &TempProject) -> Dag {
    let sources = BTreeSet::from(["events".to_string()]);
    let config: pqflow::internals::config::Config = toml::from_str(TOML).unwrap();
    Dag::load(&ProjectFiles::of(p.path()), &sources)
        .and_then(|dag| dag.with_settings(&config.models.settings))
        .unwrap()
}

fn pick(dag: &Dag, selector: &str) -> Result<Vec<String>, String> {
    let selector: Selector = selector.parse().unwrap();
    let picked = dag.select(&selector).map_err(|e| e.to_string())?;
    Ok(picked.into_iter().collect())
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (
        out.status.success(),
        String::from_utf8_lossy(&text).into_owned(),
    )
}

/// The names under `key` in the results file of `command --select selector`, sorted.
fn done(p: &TempProject, command: &str, key: &str, selector: &str) -> Vec<String> {
    let file = p.path().join("results.json");
    let results = file.to_str().unwrap();
    let (ok, text) = cli(p, &[command, "--results", results, "--select", selector]);
    assert!(ok, "{command} {selector}: {text}");
    let doc: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    let names = doc[key].as_array().unwrap().iter();
    let mut names: Vec<_> = names
        .map(|n| {
            n["name"]
                .as_str()
                .unwrap()
                .split('.')
                .next()
                .unwrap()
                .into()
        })
        .collect();
    names.sort();
    names
}

const PICKS: &[(&str, &[&str])] = &[
    ("tag:hourly", &["daily", "other"]),
    ("tag:finance", &["daily"]),
    ("+tag:hourly", &["daily", "other", "stg"]),
    ("tag:hourly+", &["daily", "other", "report"]),
    ("+tag:finance+", &["daily", "report", "stg"]),
    ("path:staging", &["other", "stg"]),
    ("path:staging/", &["other", "stg"]),
    ("path:staging/shop", &["stg"]),
    ("path:staging/shop+", &["daily", "report", "stg"]),
    ("+path:staging", &["other", "stg"]),
];

#[tokio::test]
async fn a_selector_picks_the_same_models_for_run_and_test() {
    let p = project().await;
    let (ok, text) = cli(&p, &["run"]);
    assert!(ok, "{text}");
    let dag = dag(&p);
    for (selector, expected) in PICKS {
        assert_eq!(pick(&dag, selector).unwrap(), *expected, "{selector}");
        assert_eq!(done(&p, "run", "models", selector), *expected, "{selector}");
        assert_eq!(done(&p, "test", "tests", selector), *expected, "{selector}");
    }
}

#[tokio::test]
async fn a_group_without_models_is_an_error() {
    let p = project().await;
    let with_tags = dag(&p);
    for (selector, expected) in [
        (
            "tag:hourley",
            "no model has the tag 'hourley'; the tags are finance, hourly",
        ),
        // Capital letters matter.
        (
            "+tag:Hourly",
            "no model has the tag 'Hourly'; the tags are finance, hourly",
        ),
        ("tag:", "'tag:' names no tag"),
        ("path:shop", "no model is in models/shop/"),
        // Not a part of a name.
        ("path:stag", "no model is in models/stag/"),
        ("path:", "'path:' names no folder"),
        ("path:/", "'path:/' names no folder"),
        (
            "path:models/staging",
            "no model is in models/models/staging/; leave out 'models/', as in path:staging",
        ),
        (
            "path:models",
            "no model is in models/models/; name a folder below it",
        ),
        ("tags:hourly", "unknown model 'tags:hourly'"),
    ] {
        assert_eq!(pick(&with_tags, selector).unwrap_err(), expected);
    }

    let (ok, text) = cli(&p, &["run", "--select", "tag:hourley"]);
    assert!(
        !ok && text.contains("no model has the tag 'hourley'"),
        "{text}"
    );
    let (ok, text) = cli(&p, &["test", "--select", "path:shop"]);
    assert!(
        !ok && text.contains("no model is in models/shop/"),
        "{text}"
    );
}

#[test]
fn models_from_text_have_tags_but_no_folder() {
    let sql = BTreeMap::from([("m".into(), "-- pqflow: tags=a\nSELECT 1 AS id".into())]);
    let dag = Dag::from_sql(sql, &BTreeSet::new()).unwrap();
    assert_eq!(pick(&dag, "tag:a").unwrap(), ["m"]);
    assert!(pick(&dag, "path:staging").is_err());
    let plain = BTreeMap::from([("m".into(), "SELECT 1 AS id".into())]);
    let dag = Dag::from_sql(plain, &BTreeSet::new()).unwrap();
    assert_eq!(
        pick(&dag, "tag:a").unwrap_err(),
        "no model has the tag 'a'; no model has any"
    );
}

#[test]
fn a_model_with_exactly_that_name_comes_first() {
    let sql = |tag: &str| format!("-- pqflow: tags={tag}\nSELECT 1 AS id");
    let models = BTreeMap::from([("tag:x".into(), sql("y")), ("m".into(), sql("x"))]);
    let dag = Dag::from_sql(models, &BTreeSet::new()).unwrap();
    assert_eq!(pick(&dag, "tag:x").unwrap(), ["tag:x"]);
    assert_eq!(pick(&dag, "tag:y").unwrap(), ["tag:x"]);
}

#[tokio::test]
async fn the_hint_for_a_missing_input_keeps_the_group() {
    for (selector, hint) in [
        ("tag:finance", "try --select +tag:finance\n"),
        ("tag:finance+", "try --select +tag:finance+\n"),
        ("daily", "try --select +daily\n"),
        ("daily+", "try --select +daily\n"),
    ] {
        let p = project().await;
        let (ok, text) = cli(&p, &["run", "--select", selector]);
        assert!(!ok && text.contains(hint), "{selector}: {text}");
    }
}

/// `report` was added by the `+`: upstream of the group doesn't have what it reads.
#[tokio::test]
async fn the_hint_names_the_model_when_the_group_would_not_help() {
    let p = project().await;
    p.write("models/late.sql", "SELECT id FROM stg");
    p.write(
        "models/report.sql",
        "SELECT o.id FROM other AS o JOIN late AS l USING (id)",
    );
    let (ok, text) = cli(&p, &["run", "--select", "path:staging/other+"]);
    assert!(!ok && text.contains("no model is in"), "{text}");
    let (ok, text) = cli(&p, &["run", "--select", "tag:hourly"]);
    assert!(!ok && text.contains("try --select +tag:hourly\n"), "{text}");
    let (ok, text) = cli(&p, &["run", "--select", "path:staging"]);
    assert!(ok, "{text}");
    let (ok, text) = cli(&p, &["run", "--select", "tag:hourly+"]);
    assert!(!ok && text.contains("try --select +report\n"), "{text}");
}

/// A tag says nothing about the output, so it must not build a model again.
#[tokio::test]
async fn a_tag_builds_nothing_again() {
    let p = project().await;
    let (ok, text) = cli(&p, &["run"]);
    assert!(ok, "{text}");
    let write_other = |header: &str| {
        p.write(
            "models/staging/other.sql",
            &format!("{header}SELECT id FROM events"),
        )
    };
    let nothing_built = |what: &str| {
        let (ok, text) = cli(&p, &["run"]);
        let skipped = text.matches("up to date").count();
        assert!(ok && skipped == 4, "{what}: {text}");
    };
    for header in [
        "-- pqflow: tags=daily, a-b.c_1\n",
        "",
        "--pqflow:tags = [\"x\"]\r\n",
    ] {
        write_other(header);
        nothing_built(header);
    }
    for tags in [r#"tags = ["other"]"#, ""] {
        p.write(
            "pqflow.toml",
            &TOML.replace(r#"tags = ["hourly", "finance"]"#, tags),
        );
        nothing_built(tags);
    }
}

#[tokio::test]
async fn a_view_can_have_tags_and_the_catalog_lists_them() {
    let p = project().await;
    p.write(
        "models/report.sql",
        "-- pqflow: materialized=view\n-- pqflow: tags=b,a,b\nSELECT id FROM daily",
    );
    let project = load_project(p.path()).unwrap();
    assert_eq!(pick(project.dag(), "tag:a").unwrap(), ["report"]);
    let (ok, text) = cli(&p, &["catalog"]);
    assert!(ok, "{text}");
    let doc: Value = serde_json::from_str(&text).unwrap();
    let tags = |name: &str| {
        let models = doc["models"].as_array().unwrap();
        let model = models.iter().find(|m| m["name"] == name).unwrap();
        model["settings"]["tags"].clone()
    };
    assert_eq!(tags("report"), serde_json::json!(["a", "b"]));
    assert_eq!(tags("daily"), serde_json::json!(["finance", "hourly"]));
    assert_eq!(tags("stg"), Value::Null);
}

#[test]
fn a_tag_has_letters_digits_and_a_few_signs() {
    let error = |header: &str| {
        let sql = BTreeMap::from([("m".into(), format!("-- pqflow: {header}\nSELECT 1 AS id"))]);
        format!("{:#}", Dag::from_sql(sql, &BTreeSet::new()).unwrap_err())
    };
    for bad in ["two words", "a+", "a:b", "a/b"] {
        assert_eq!(
            error(&format!("tags={bad}")),
            format!("model 'm': the tag '{bad}' may have only letters, digits, '_', '-' and '.'")
        );
    }
    let toml: pqflow::internals::config::Config =
        toml::from_str("[sources]\n[models.m]\ntags = []").unwrap();
    let sql = BTreeMap::from([("m".into(), "SELECT 1 AS id".into())]);
    let err = Dag::from_sql(sql, &BTreeSet::new())
        .unwrap()
        .with_settings(&toml.models.settings)
        .unwrap_err();
    assert_eq!(err.to_string(), "model 'm' sets tags with no tag");
}
