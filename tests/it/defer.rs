//! `run --defer`: a change is tried in an `output_dir` of its own, and the models that haven't
//! changed are read from that of production. And `run --no-publish`.

use crate::common::TempProject;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::{Project, RunOptions};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const LINES: &str = "SELECT country, euros FROM orders";
const REPORT: &str = "SELECT country, sum(euros) AS euros FROM lines GROUP BY country";
const TWICE: &str = "SELECT country, sum(euros) * 2 AS euros FROM lines GROUP BY country";
const AS_BEFORE: [&str; 2] = ["AT 10", "DE 20"];
const DOUBLED: [&str; 2] = ["AT 20", "DE 40"];

fn write_to(p: &TempProject, output_dir: &str, more: &str) {
    let sources = "[sources]\norders = \"data/orders.csv\"\n";
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n{sources}{more}"),
    );
}

/// A project that production has built in `prod`, and that writes to `out` from now on.
fn project(models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/orders.csv", "id,country,euros\n1,AT,10\n2,DE,20\n");
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    write_to(&p, "prod", "");
    succeeds(&p, &["run"]);
    write_to(&p, "out", "");
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = String::from_utf8([o.stdout, o.stderr].concat()).unwrap();
    (o.status.success(), text)
}

fn succeeds(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(ok, "{args:?}: {text}");
    text
}

fn fails(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(!ok, "{args:?}: {text}");
    text
}

/// Run with `--defer prod`. What production has must stay as it is.
fn defer(p: &TempProject, args: &[&str]) -> String {
    let before = files(&p.path().join("prod"));
    let text = succeeds(p, &[&["run", "--defer", "prod"], args].concat());
    assert!(before == files(&p.path().join("prod")), "{text}");
    text
}

fn files(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => found.extend(files(&path)),
            false => drop(found.insert(path.clone(), std::fs::read(&path).unwrap())),
        }
    }
    found
}

/// The outputs in `out`, sorted.
fn built(p: &TempProject) -> Vec<String> {
    let entries = std::fs::read_dir(p.path().join("out")).unwrap();
    let names = entries.map(|e| e.unwrap().file_name().into_string().unwrap());
    let mut names: Vec<String> = names
        .filter(|name| !name.starts_with('.'))
        .map(|name| name.trim_end_matches(".parquet").to_string())
        .collect();
    names.sort();
    names
}

/// The rows of `report`, such as `AT 20`.
fn report(p: &TempProject) -> Vec<String> {
    let sql = "SELECT concat(country, ' ', euros) AS line FROM report ORDER BY line";
    let text = succeeds(p, &["query", sql]);
    let lines = text.lines().filter(|l| l.starts_with('|')).skip(1);
    lines
        .map(|l| l.trim_matches(['|', ' ']).to_string())
        .collect()
}

/// Case H01 of pqflow-testbed.
#[test]
fn builds_only_what_is_other_than_in_production() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    p.write("models/report.sql", TWICE);
    let plan = defer(&p, &["--dry-run"]);
    assert!(plan.contains("1 to build;"), "{plan}");
    assert!(!plan.contains("warning"), "{plan}");
    let text = defer(&p, &[]);
    assert!(
        text.contains("reading 1 model from prod: lines\n"),
        "{text}"
    );
    assert_eq!(built(&p), ["report"]);
    assert_eq!(report(&p), DOUBLED);
    assert!(defer(&p, &[]).contains("1 skipped"));

    // New rows in production reach what is built here.
    p.write("data/orders.csv", "id,country,euros\n1,AT,10\n2,DE,30\n");
    write_to(&p, "prod", "");
    succeeds(&p, &["run", "--select", "lines"]);
    write_to(&p, "out", "");
    defer(&p, &[]);
    assert_eq!(built(&p), ["report"]);
    assert_eq!(report(&p), ["AT 20", "DE 60"]);

    // Without the option, everything is built here.
    succeeds(&p, &["run"]);
    assert_eq!(built(&p), ["lines", "report"]);
}

#[test]
fn nothing_is_built_without_a_change() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    let explained = format!("-- One row for each order.\n{LINES}");
    p.write("models/lines.sql", &explained);
    let text = defer(&p, &[]);
    assert!(
        text.contains("reading 2 models from prod: lines, report\n"),
        "{text}"
    );
    assert!(built(&p).is_empty());
}

/// What reads a changed model is built too, and what was built here once is read from here.
#[test]
fn what_reads_a_change_is_built() {
    let models = [
        ("lines", LINES),
        ("report", REPORT),
        ("countries", "SELECT DISTINCT country FROM orders"),
    ];
    let p = project(&models);
    p.write(
        "models/lines.sql",
        "SELECT country, euros * 2 AS euros FROM orders",
    );
    defer(&p, &[]);
    assert_eq!(built(&p), ["lines", "report"]);
    assert_eq!(report(&p), DOUBLED);
    p.write("models/lines.sql", LINES);
    defer(&p, &[]);
    assert_eq!(report(&p), AS_BEFORE);
}

/// A view has no output, so its readers stand for it.
#[test]
fn a_changed_view_builds_what_reads_it() {
    let view = |sql: &str| format!("-- pqflow: materialized=view\n{sql}");
    let p = project(&[("lines", &view(LINES)), ("report", REPORT)]);
    defer(&p, &[]);
    assert!(built(&p).is_empty());
    let doubled = view("SELECT country, euros * 2 AS euros FROM orders");
    p.write("models/lines.sql", &doubled);
    defer(&p, &[]);
    assert_eq!(built(&p), ["report"]);
    assert_eq!(report(&p), DOUBLED);
}

/// A model that is asked for by name is built, changed or not.
#[test]
fn a_selected_model_is_built_from_what_production_has() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    fails(&p, &["run", "--select", "report"]);
    let text = defer(&p, &["--select", "report"]);
    assert!(!text.contains("warning"), "{text}");
    assert_eq!(built(&p), ["report"]);
    assert_eq!(report(&p), AS_BEFORE);
}

#[test]
fn a_model_of_other_sql_that_is_not_selected_is_read_with_a_warning() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    p.write("models/lines.sql", "SELECT country, 1 AS euros FROM orders");
    for args in [&["--dry-run"][..], &[]] {
        let text = defer(&p, &[&["--select", "report"], args].concat());
        assert!(
            text.contains(
                "'lines' is read from prod, where it was built with other SQL or settings"
            ),
            "{text}"
        );
    }
    assert_eq!(report(&p), AS_BEFORE);
}

/// `--full` and `--full-refresh` ask for a build here.
#[test]
fn full_builds_everything_here() {
    let log = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
               SELECT id FROM orders";
    let p = project(&[("lines", LINES), ("report", REPORT), ("log", log)]);
    defer(&p, &["--full-refresh"]);
    assert_eq!(built(&p), ["log"]);
    defer(&p, &["--full"]);
    assert_eq!(built(&p), ["lines", "log", "report"]);
}

#[test]
fn a_folder_without_outputs_or_the_own_one_is_an_error() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    for (folder, why) in [
        ("prd", "there is no run state in prd"),
        ("out", "is the output_dir of this project"),
        ("out/../out", "is the output_dir of this project"),
        ("out/sub", "overlaps output_dir"),
    ] {
        let text = fails(&p, &["run", "--defer", folder]);
        assert!(text.contains(why), "{folder}: {text}");
    }
    assert!(!p.path().join("out").exists());
}

#[test]
fn tests_read_what_production_has() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    p.write("models/report.sql", TWICE);
    write_to(
        &p,
        "out",
        "[tests.report]\ncountry = [\"not_null\", { relationships = { table = \"lines\", column = \"country\" } }]\n",
    );
    let text = defer(&p, &["--test"]);
    assert!(text.contains("tests: 2 passed"), "{text}");
}

/// The table stays behind until a run without the option.
/// The rename belongs to the project that writes to the folder, and nothing is written there here.
#[test]
fn a_renamed_history_names_the_one_that_production_has() {
    let history = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=euros\n\
                   -- pqflow: unique_key=id\n-- pqflow: keep_history=true\n\
                   SELECT id, country, euros FROM orders";
    let p = project(&[("customers", history), ("other", "SELECT id FROM orders")]);
    let models = p.path().join("models");
    std::fs::rename(models.join("customers.sql"), models.join("clients.sql")).unwrap();
    let wanted = "model 'clients' starts empty, but the output of 'customers' is still in prod, \
                  which had the same SQL and is no model any more. If 'clients' is its new name, \
                  run `pqflow rename customers clients` first, with prod as the output_dir";
    for args in [&["--dry-run"][..], &[]] {
        let text = defer(&p, args);
        assert_eq!(text.matches(wanted).count(), 1, "{text}");
    }
    // It has rows of its own here by now.
    assert!(!defer(&p, &[]).contains("starts empty"));

    write_to(&p, "prod", "");
    succeeds(&p, &["rename", "customers", "clients"]);
    write_to(&p, "new", "");
    assert!(!defer(&p, &[]).contains("starts empty"));
}

#[test]
fn no_publish_leaves_the_table_for_the_next_run() {
    let p = project(&[("lines", LINES), ("report", REPORT)]);
    let publish = "[models.report]\npublish = { type = \"file\", path = \"exports/report.csv\" }\n";
    write_to(&p, "out", publish);
    let exported = p.path().join("exports/report.csv");
    for args in [&["run", "--no-publish"][..], &["run", "--no-publish"]] {
        let text = succeeds(&p, args);
        assert!(!text.contains("publish"), "{text}");
        assert!(!exported.exists());
    }
    let text = succeeds(&p, &["run"]);
    assert!(text.contains("published 2 rows"), "{text}");
    assert!(exported.exists());
}

/// Production in a bucket: a folder there is only the objects that its run state lists.
#[tokio::test]
async fn reads_the_objects_that_production_lists() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    use_store(Scheme::S3, "deferred-to", store.clone());
    let sources = "[sources]\norders = \"data/orders.csv\"\n";
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/orders.csv", "id,country,euros\n1,AT,10\n2,DE,20\n");
    let load = |output_dir: &str, report: &str| {
        let lines = format!("-- pqflow: partition_by=country\n{LINES}");
        let config = format!("output_dir = \"{output_dir}\"\n{sources}");
        let loader = Project::loader(p.path()).config(config);
        let loader = loader.model("lines", lines).model("report", report);
        loader.load().unwrap()
    };
    let production = load("s3://deferred-to/prod", REPORT);
    production.run(&RunOptions::default()).await.unwrap();
    let folder = ObjectPath::from("prod/lines/country=DE");
    let listed = store.list_with_delimiter(Some(&folder)).await.unwrap();
    let object = &listed.objects[0].location;
    let bytes = store.get(object).await.unwrap().bytes().await.unwrap();
    let left = ObjectPath::from("prod/lines/country=DE/left-by-a-crash.parquet");
    store.put(&left, bytes.into()).await.unwrap();

    let mut options = RunOptions::default();
    options.defer = Some("s3://deferred-to/prod".to_string());
    let report = load("out", TWICE).run(&options).await.unwrap();
    let names: Vec<&str> = report.models.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(names, ["report"]);
    write_to(&p, "out", "");
    p.write("models/report.sql", TWICE);
    assert_eq!(self::report(&p), DOUBLED);
}
