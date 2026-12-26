use crate::common::{write_events, TempProject};
use pqflow::internals::compile::{self, Report};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeMap;
use std::path::Path;

async fn compile(project: &Path, substrait: bool) -> anyhow::Result<Report> {
    let loaded = load_project(project)?;
    compile::compile(&Work::on(&loaded), substrait).await
}

async fn project(models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_events(&project, &[(1, 1, "SE"), (2, 2, "SE"), (3, 3, "DK")]).await;
    project
}

fn snapshot(dir: &Path, into: &mut BTreeMap<String, Option<Vec<u8>>>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            into.insert(path.display().to_string(), None);
            snapshot(&path, into);
        } else {
            into.insert(
                path.display().to_string(),
                Some(std::fs::read(&path).unwrap()),
            );
        }
    }
}

const BY_COUNTRY: &str = "SELECT country, COUNT(*) AS n FROM events GROUP BY country";

#[tokio::test]
async fn prints_every_model_in_run_order_before_any_run() {
    let p = project(&[
        (
            "b_view",
            "-- pqflow: materialized=view\nSELECT * FROM a_totals",
        ),
        ("a_totals", BY_COUNTRY),
    ])
    .await;
    assert!(!p.path().join("out").exists());

    let report = compile(p.path(), false).await.unwrap();

    assert_eq!((report.failed, report.total), (0, 2));
    let first = report.text.find("a_totals  <- events (source)").unwrap();
    let second = report.text.find("b_view").unwrap();
    assert!(first < second);
    assert!(report.text.contains("Aggregate"), "{}", report.text);
}

#[tokio::test]
async fn a_view_prints_its_plan_and_reads_the_table_model() {
    let p = project(&[
        ("totals", BY_COUNTRY),
        (
            "v",
            "-- pqflow: materialized=view\nSELECT * FROM totals WHERE n > 1",
        ),
    ])
    .await;

    let report = compile(p.path(), false).await.unwrap();

    let section = &report.text[report.text.find("v       <- totals").unwrap()..];
    assert!(section.contains("Filter"), "{section}");
}

#[tokio::test]
async fn an_invalid_model_prints_its_error_and_the_rest_still_print() {
    let p = project(&[("bad", "SELECT nope FROM events"), ("good", BY_COUNTRY)]).await;

    let report = compile(p.path(), false).await.unwrap();

    assert_eq!((report.failed, report.total), (1, 2));
    assert!(
        report.text.contains("error: planning model 'bad'"),
        "{}",
        report.text
    );
    assert!(report.text.contains("Aggregate"), "{}", report.text);
}

#[tokio::test]
async fn compile_leaves_the_project_unchanged() {
    let p = project(&[("totals", BY_COUNTRY)]).await;
    let mut before = BTreeMap::new();
    snapshot(p.path(), &mut before);

    compile(p.path(), false).await.unwrap();

    let mut after = BTreeMap::new();
    snapshot(p.path(), &mut after);
    assert!(before == after);
    assert!(!p.path().join("out").exists());
}

#[cfg(not(feature = "substrait"))]
#[tokio::test]
async fn substrait_needs_the_feature() {
    let p = project(&[("totals", BY_COUNTRY)]).await;

    let err = compile(p.path(), true).await.err().unwrap();

    assert!(format!("{err:#}").contains("--features substrait"));
    assert!(!p.path().join("out/substrait").exists());
}
