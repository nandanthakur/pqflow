//! `pqflow test --select`: only the tests of the selected models run.

use crate::common::fake_store::FakeStore;
use crate::common::{write_events, TempProject};
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::query::Reader;
use pqflow::internals::ProjectFiles;
use pqflow::internals::{checks, data_tests, load_project, test_select, unit_tests, Work};
use serde_json::Value;
use std::process::Command;
use std::sync::Arc;
use std::time::SystemTime;

/// `a` -> `m` -> the view `v` -> `n`, all built, and `b` -> `other`, which can't be:
/// `b` has no file.
async fn project() -> TempProject {
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    p.write(
        "pqflow.toml",
        r#"output_dir = "out"
[sources]
a = { path = "data/events.parquet", freshness = "1 day" }
b = { path = "data/gone.parquet", freshness = "1 day" }
[tests]
a.id = ["not_null"]
b.id = ["not_null"]
m.id = ["not_null", "unique"]
v.id = ["not_null"]
n.id = ["not_null"]
other.id = ["not_null"]
[unit_tests.of_m]
model = "m"
given.a = [{ id = 1, ts = "2026-01-01 00:00:00", country = "SE" }]
expect = [{ id = 1 }]
[unit_tests.of_n]
model = "n"
given.v = [{ id = 1 }]
expect = [{ id = 1 }]
"#,
    );
    p.write("models/m.sql", "SELECT id FROM a");
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM m",
    );
    p.write("models/n.sql", "SELECT id FROM v");
    p.write("models/other.sql", "SELECT id FROM b");
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    for (name, sql) in [
        ("on_a", "SELECT * FROM a WHERE id < 0"),
        ("on_m", "SELECT * FROM m WHERE id < 0"),
        ("on_v", "SELECT * FROM v WHERE id < 0"),
        ("on_n", "SELECT * FROM n WHERE id < 0"),
        ("on_other", "SELECT * FROM other WHERE id < 0"),
    ] {
        p.write(&format!("data_tests/{name}.sql"), sql);
    }
    let (ok, text) = cli(&p, &["run", "--select", "m+"]);
    assert!(ok, "{text}");
    p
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

/// Whether `pqflow test <args>` passed, what it printed, and each test in the results
/// file as `kind name`.
fn test(p: &TempProject, args: &[&str]) -> (bool, String, Vec<String>) {
    let file = p.path().join("results.json");
    let args = [&["test", "--results", file.to_str().unwrap()], args].concat();
    let (ok, text) = cli(p, &args);
    let doc: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    let tests = doc["tests"].as_array().unwrap().iter();
    let names = tests.map(|t| format!("{} {}", t["kind"], t["name"]).replace('"', ""));
    (ok, text, names.collect())
}

#[tokio::test]
async fn each_form_of_selection_runs_the_tests_of_its_models() {
    let p = project().await;
    let of_all = [
        "unit of_m",
        "unit of_n",
        "freshness a",
        "column a.id not_null",
        "column m.id not_null",
        "column m.id unique",
        "column n.id not_null",
        "column v.id not_null",
        "sql on_m",
        "sql on_n",
        "sql on_v",
    ];
    // `on_v` reads `m` through the view.
    let of_m = [
        "unit of_m",
        "freshness a",
        "column a.id not_null",
        "column m.id not_null",
        "column m.id unique",
        "sql on_m",
        "sql on_v",
    ];
    // `n` and `v` read `m`, not its source.
    let of_n = ["unit of_n", "column n.id not_null", "sql on_n"];
    let of_v = ["column v.id not_null", "sql on_v"];
    for (selector, expected) in [
        ("m", &of_m[..]),
        ("v", &of_v),
        ("n", &of_n),
        ("m+", &of_all),
        ("+n", &of_all),
        ("+v+", &of_all),
    ] {
        let (ok, text, names) = test(&p, &["--select", selector]);
        assert!(ok, "{selector}: {text}");
        assert_eq!(names, expected, "{selector}");
        let total = format!("all {} tests passed", expected.len());
        assert!(text.contains(&total), "{selector}: {text}");
    }
}

#[tokio::test]
async fn unit_with_select_runs_the_unit_tests_of_the_selected_models() {
    let p = project().await;
    let (ok, text, names) = test(&p, &["--unit", "--select", "n"]);
    assert!(ok, "{text}");
    assert_eq!(names, ["unit of_n"]);

    // `v` has other tests, but no unit test.
    let (ok, text, names) = test(&p, &["--unit", "--select", "v"]);
    assert!(ok && text.contains("no tests selected"), "{text}");
    assert!(names.is_empty());
}

#[tokio::test]
async fn a_view_that_is_selected_brings_the_tests_of_its_source() {
    let p = project().await;
    p.write(
        "models/view_of_a.sql",
        "-- pqflow: materialized=view\nSELECT id FROM a",
    );
    p.write("models/through.sql", "SELECT id FROM view_of_a");
    for selector in ["view_of_a", "through"] {
        let (ok, text, names) = test(&p, &["-s", selector]);
        assert!(ok, "{text}");
        assert_eq!(names, ["freshness a", "column a.id not_null"], "{selector}");
    }
}

#[tokio::test]
async fn an_unknown_model_fails_as_in_run() {
    let p = project().await;
    let (ok, text, names) = test(&p, &["--select", "nope+"]);
    assert!(!ok && names.is_empty(), "{text}");
    let (_, run) = cli(&p, &["run", "--select", "nope+"]);
    assert!(run.contains("unknown model 'nope'"), "{run}");
    assert_eq!(text, run);
}

#[tokio::test]
async fn a_selection_without_tests_says_so_and_passes() {
    let p = project().await;
    p.write("models/untested.sql", "SELECT 1 AS id");
    let (ok, text, names) = test(&p, &["--select", "untested"]);
    assert!(ok, "{text}");
    assert_eq!(text, "no tests selected\n");
    assert!(names.is_empty());
}

#[tokio::test]
async fn a_sql_test_that_also_reads_an_unbuilt_model_fails() {
    let p = project().await;
    p.write(
        "data_tests/both.sql",
        "SELECT m.id FROM m JOIN other USING (id)",
    );
    let (ok, text, names) = test(&p, &["--select", "m"]);
    assert!(!ok && names.contains(&"sql both".to_string()), "{text}");
    assert!(
        text.contains("model 'other' has not been built") || text.contains("source 'b' not found"),
        "{text}"
    );
}

/// What it reads isn't known, so it may well be a test of the selected model.
#[tokio::test]
async fn a_sql_test_that_cannot_be_parsed_is_reported_with_every_selection() {
    let p = project().await;
    p.write("data_tests/typo.sql", "SELEC * FROM m");
    let (ok, text, names) = test(&p, &["--select", "n"]);
    assert!(!ok && names.contains(&"sql typo".to_string()), "{text}");
}

#[tokio::test]
async fn checks_on_a_table_that_does_not_exist_are_still_an_error() {
    let p = project().await;
    let toml = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write(
        "pqflow.toml",
        &toml.replace("other.id =", "othr.id = [\"unique\"]\nother.id ="),
    );
    let (ok, text) = cli(&p, &["test", "--select", "m"]);
    assert!(!ok && text.contains("tests name 'othr'"), "{text}");
}

/// Whether running every kind of test of the models that `selector` picks passes.
async fn all_pass(p: &TempProject, selector: &str) -> bool {
    let loaded = load_project(p.path()).unwrap();
    let sql_tests = data_tests::load(&ProjectFiles::of(p.path())).unwrap();
    let selected = loaded.dag().select(&selector.parse().unwrap()).unwrap();
    let (loaded, sql_tests) = test_select::narrow(&loaded, sql_tests, &selected);
    let units = unit_tests::run(&loaded).await.unwrap();
    let freshness = checks::run_freshness(&loaded, SystemTime::now())
        .await
        .unwrap();
    let work = Work::on(&loaded);
    let mut reader = Reader::new(&work);
    let columns = checks::run_with(&mut reader).await.unwrap();
    let sql = data_tests::run_with(&mut reader, sql_tests).await.unwrap();
    assert_eq!((units.len(), freshness.len(), columns.len(), sql.len()), {
        (1, 1, 3, 1)
    });
    units.iter().all(|t| t.passed())
        && freshness.iter().all(|t| t.passed())
        && columns.iter().all(|t| t.passed())
        && sql.iter().all(|t| t.passed())
}

#[tokio::test]
async fn a_source_that_no_selected_test_needs_is_not_opened() {
    let store = Arc::new(FakeStore::default());
    use_store(Scheme::S3, "test-select", store.clone());
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "SE")]).await;
    let file = std::fs::read(p.path().join("data/events.parquet")).unwrap();
    store.put(&"b.parquet".into(), file.into()).await.unwrap();
    let mut toml = String::from(
        r#"output_dir = "out"
[sources]
a = { path = "data/events.parquet", freshness = "1 day" }
b = { path = "s3://test-select/b.parquet", freshness = "1 day" }
"#,
    );
    let row = r#"{ id = 1, ts = "2026-01-01 00:00:00", country = "SE" }"#;
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    for (source, view) in [("a", "of_a"), ("b", "of_b")] {
        toml += &format!(
            "[tests.{source}]\nid = [\"not_null\"]\n\
             [tests.{view}]\nid = [\"not_null\", \"unique\"]\n\
             [unit_tests.{view}]\nmodel = \"{view}\"\ngiven.{source} = [{row}]\n\
             expect = [{{ id = 1 }}]\n"
        );
        p.write(
            &format!("models/{view}.sql"),
            &format!("-- pqflow: materialized=view\nSELECT id FROM {source}"),
        );
        p.write(
            &format!("data_tests/{view}.sql"),
            &format!("SELECT * FROM {view} WHERE id < 0"),
        );
    }
    p.write("pqflow.toml", &toml);

    assert!(all_pass(&p, "of_a").await);
    assert_eq!(store.take(), (0, 0));
    assert!(all_pass(&p, "of_b").await);
    assert_ne!(store.take(), (0, 0));
}
