//! `replace = "after_tests"`: with `--test`, a new output takes the place of the old one only
//! when it passes its tests.

use crate::common::TempProject;
use crate::run_tests::{is_built, project, run};
use futures::TryStreamExt;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeMap;
use std::sync::Arc;

const AFTER: &str = "-- pqflow: replace=after_tests\n";
const MERGE: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n\
                     -- pqflow: unique_key=n\n";
const UNIQUE: &str = "[tests.m]\nid = [\"unique\"]\n";
const GOOD: &str = "id,n\n1,10\n2,20\n";
const BAD: &str = "id,n\n1,10\n2,20\n2,30\n";
const BETTER: &str = "id,n\n1,10\n2,20\n3,30\n";

fn model(header: &str) -> String {
    format!("{AFTER}{header}SELECT id, n FROM t")
}

/// `m` built from `GOOD`, and then `source` in its place.
fn built(toml: &str, models: &[(&str, &str)], source: &str) -> TempProject {
    let p = project(toml, models);
    p.write("data/t.csv", GOOD);
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    p.write("data/t.csv", source);
    p
}

/// Every file of the outputs with what is in it, but not the run state.
async fn files(store: &dyn ObjectStore) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
    for meta in listed {
        let path = meta.location.to_string();
        if !path.contains(".pqflow") {
            let bytes = store.get(&meta.location).await.unwrap().bytes().await;
            files.insert(path, bytes.unwrap().to_vec());
        }
    }
    files
}

fn local(p: &TempProject) -> LocalFileSystem {
    LocalFileSystem::new_with_prefix(p.path().join("out")).unwrap()
}

/// The case of issue 337.
#[tokio::test]
async fn a_bad_output_does_not_replace_a_good_one() {
    for header in ["", "-- pqflow: partition_by=n\n", MERGE] {
        let p = built(UNIQUE, &[("m", &model(header))], BAD);
        let before = files(&local(&p)).await;
        // Nothing has changed the second time, but the model isn't up to date.
        for _ in 0..2 {
            let r = run(&p, &["--test"]);
            assert!(!r.ok, "{header}: {}", r.text);
            assert_eq!(r.model("m"), "tests_failed", "{header}");
            assert_eq!(r.model_error("m"), "unique test on m.id: 1 failing row");
            assert_eq!(r.test("m.id unique"), "failed");
            let line = "- m  not built: its new output failed its tests, so the one before stays";
            assert!(r.text.contains(line), "{}", r.text);
            assert_eq!(files(&local(&p)).await, before, "{header}: {}", r.text);
        }
        p.write("data/t.csv", BETTER);
        let r = run(&p, &["--test"]);
        assert!(r.ok, "{header}: {}", r.text);
        assert_ne!(files(&local(&p)).await, before, "{header}");
        let r = run(&p, &["--test"]);
        assert_eq!(r.model("m"), "skipped", "{header}: {}", r.text);
        assert_eq!(r.test("m.id unique"), "passed");
    }
}

#[test]
fn what_reads_it_waits_and_the_rest_goes_on() {
    let publish = "[models.m]\npublish = { type = \"file\", path = \"exports/m.csv\" }\n";
    let m = model("");
    let models = [
        ("m", m.as_str()),
        ("reader", "SELECT * FROM m"),
        ("other", "SELECT n FROM t"),
    ];
    let p = project(&format!("{UNIQUE}{publish}"), &models);
    p.write("data/t.csv", BAD);
    for jobs in ["1", "4"] {
        let r = run(&p, &["--test", "-j", jobs]);
        assert!(!r.ok, "{}", r.text);
        assert_eq!(r.model("reader"), "not_run", "{}", r.text);
        assert!(!is_built(&p, "m") && !is_built(&p, "reader"));
        assert!(is_built(&p, "other"));
        assert!(!p.path().join("exports/m.csv").exists());
    }
}

/// It would be too late for those that need a later model: they hold back what they always do.
#[test]
fn a_test_decides_when_all_else_it_reads_comes_before() {
    let relation = |to: &str| {
        format!("[tests.m]\nid = [{{ relationships = {{ table = \"{to}\", column = \"id\" }} }}]\n")
    };
    let up = "SELECT id FROM known";
    let of_seen = format!("{AFTER}SELECT t.id, t.n FROM t LEFT JOIN seen ON t.id = seen.id");
    for (to, m, decides) in [
        ("known", model(""), true),
        ("up", of_seen.clone(), true),
        ("seen", of_seen, true),
        ("up", model(""), false),
        ("later", model(""), false),
    ] {
        let toml = format!("known = \"data/known.csv\"\n{}", relation(to));
        let p = project(
            &toml,
            &[
                ("up", up),
                ("seen", "-- pqflow: materialized=view\nSELECT id FROM up"),
                ("m", &m),
                (
                    "later",
                    "-- pqflow: materialized=view\nSELECT id FROM m WHERE id < 3",
                ),
            ],
        );
        p.write("data/known.csv", "id\n1\n2\n");
        p.write("data/t.csv", BETTER);
        let r = run(&p, &["--test"]);
        assert_eq!(r.model("m"), "tests_failed", "{to}: {}", r.text);
        assert_eq!(is_built(&p, "m"), !decides, "{to}: {}", r.text);
    }
}

#[test]
fn a_sql_test_decides_too() {
    let p = project("", &[("m", &model(""))]);
    p.write("data_tests/no_three.sql", "SELECT * FROM m WHERE id = 3");
    p.write("data/t.csv", BETTER);
    let r = run(&p, &["--test"]);
    assert_eq!(r.test("no_three"), "failed", "{}", r.text);
    assert!(!is_built(&p, "m"));
    p.write("data_tests/no_three.sql", "SELECT nothing FROM m");
    let r = run(&p, &["--test"]);
    assert_eq!(r.test("no_three"), "failed", "{}", r.text);
    assert!(!is_built(&p, "m"), "one that can't run fails");
    p.write("data_tests/no_three.sql", "SELECT * FROM m WHERE id = 4");
    assert!(run(&p, &["--test"]).ok);
    assert!(is_built(&p, "m"));
}

#[test]
fn a_warning_replaces_and_is_printed_once() {
    let toml = "[tests.m]\nid = [{ check = \"unique\", severity = \"warn\" }]\n";
    let p = project(toml, &[("m", &model(""))]);
    p.write("data/t.csv", BAD);
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.text.matches("⚠ unique").count(), 1, "{}", r.text);
    assert!(is_built(&p, "m"));
}

/// Neither tested nor passed.
#[test]
fn a_build_that_fails_leaves_its_tests_undone() {
    let p = built(UNIQUE, &[("m", &model(""))], GOOD);
    let bad = format!("{AFTER}SELECT CAST('x' || id AS INT) AS id, n FROM t");
    p.write("models/m.sql", &bad);
    let r = run(&p, &["--test"]);
    assert_eq!(r.model("m"), "failed", "{}", r.text);
    assert_eq!(r.test("m.id unique"), "not_run");
    assert!(is_built(&p, "m"));
}

#[test]
fn a_run_without_tests_replaces_and_says_so() {
    let p = built(UNIQUE, &[("m", &model(""))], BAD);
    let r = run(&p, &[]);
    assert!(r.ok, "{}", r.text);
    let warning = "model 'm' sets replace = \"after_tests\", but this run doesn't test";
    assert!(r.text.contains(warning), "{}", r.text);
    assert_eq!(r.model("m"), "built");
}

/// The snapshots with an erased key go before the output does, so the tests come before both.
#[tokio::test]
async fn a_rejected_output_erases_nothing() {
    let header = format!("{MERGE}-- pqflow: erase_when=\"id = 9\"\n-- pqflow: keep_snapshots=2\n");
    let p = built(UNIQUE, &[("m", &model(&header))], BETTER);
    run(&p, &["--test"]);
    let before = files(&local(&p)).await;
    assert!(before.keys().any(|path| path.contains(".snapshots")));
    p.write("data/t.csv", "id,n\n1,10\n2,20\n9,30\n1,40\n");
    let r = run(&p, &["--test"]);
    assert_eq!(r.model("m"), "tests_failed", "{}", r.text);
    assert_eq!(files(&local(&p)).await, before);
}

/// Rejected, and killed during the tests, in a local folder and in object storage.
#[tokio::test]
async fn a_run_that_dies_during_the_tests_leaves_the_old_output() {
    let min = "n = [{ check = { range = { min = 15 } }, severity = \"quarantine\" }]\n";
    let cases = [
        ("", ""),
        ("-- pqflow: partition_by=n\n", ""),
        (MERGE, ""),
        ("", min),
        (MERGE, min),
    ];
    for (i, (header, quarantine)) in cases.into_iter().enumerate() {
        let toml = format!("{UNIQUE}{quarantine}");
        for is_remote in [false, true] {
            let p = built(&toml, &[("m", &model(header))], GOOD);
            let store: Arc<dyn ObjectStore> = match is_remote {
                true => Arc::new(InMemory::new()),
                false => Arc::new(local(&p)),
            };
            if is_remote {
                let bucket = format!("after-tests-{i}");
                use_store(Scheme::S3, &bucket, store.clone());
                let toml = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
                let remote = format!("output_dir = \"s3://{bucket}\"");
                p.write(
                    "pqflow.toml",
                    &toml.replace("output_dir = \"out\"", &remote),
                );
            }
            let try_run = async |stop| {
                let loaded = load_project(p.path()).unwrap();
                let options = RunOptions {
                    stop,
                    test: true,
                    skip_up_to_date: true,
                    ..RunOptions::default()
                };
                runner::run_with(&Work::on(&loaded), &options).await
            };
            let is_output = |files: BTreeMap<String, Vec<u8>>| -> BTreeMap<String, Vec<u8>> {
                let mut files = files;
                files.retain(|path, _| !path.contains(".staging"));
                files
            };
            try_run(None).await.unwrap();
            let before = files(&*store).await;
            assert!(!before.is_empty());

            p.write("data/t.csv", BAD);
            try_run(None).await.unwrap_err();
            assert_eq!(files(&*store).await, before, "{header} {is_remote}");
            p.write("data/t.csv", BETTER);
            let e = try_run(Some(Stop::AfterDeciding)).await.unwrap_err();
            assert!(format!("{e:#}").contains("stopped"), "{e:#}");
            assert_eq!(is_output(files(&*store).await), before, "{header}");
            assert_eq!(try_run(None).await.unwrap().len(), 1);
            let after = files(&*store).await;
            assert_ne!(after, before);
            assert_eq!(is_output(after.clone()), after, "nothing is left staged");
        }
    }
}

/// The bad rows of an output that is rejected don't go into quarantine: the file there belongs to
/// the output that stays.
#[tokio::test]
async fn a_rejected_output_leaves_the_quarantine_as_it_was() {
    let quarantine = "n = [{ check = { range = { max = 99 } }, severity = \"quarantine\" }]\n\
                      [models.m]\nmax_quarantined = 1\n";
    let toml = format!("{UNIQUE}{quarantine}");
    let query = |p: &TempProject| {
        let sql = "SELECT id, n FROM quarantine.m";
        let loaded = load_project(p.path()).unwrap();
        async move {
            let rows = runner::query(&Work::on(&loaded), sql).await.unwrap();
            rows.count().await.unwrap()
        }
    };
    let p = built(&toml, &[("m", &model(""))], &format!("{BAD}4,400\n"));
    assert_eq!(query(&p).await, 0);
    let before = files(&local(&p)).await;
    assert!(before.keys().any(|path| path.contains(".quarantine/")));
    let r = run(&p, &["--test"]);
    assert_eq!(r.model("m"), "tests_failed", "{}", r.text);
    assert_eq!(files(&local(&p)).await, before, "{}", r.text);

    // Too many are bad, which the run says even though a test would fail as well.
    p.write("data/t.csv", &format!("{BAD}4,400\n5,500\n"));
    let r = run(&p, &["--test"]);
    let expected = "2 of 5 rows of model 'm' would go into quarantine";
    assert!(!r.ok && r.text.contains(expected), "{}", r.text);
    assert_eq!(files(&local(&p)).await, before, "{}", r.text);

    // The tests don't see the row that is left out, here a second 1.
    p.write("data/t.csv", &format!("{BETTER}1,400\n"));
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(query(&p).await, 1);
    assert!(!files(&local(&p))
        .await
        .keys()
        .any(|f| f.contains("staging")));
}

#[test]
fn it_needs_a_model_that_writes_its_whole_output() {
    let append = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=n\n";
    for header in ["-- pqflow: materialized=view\n", append] {
        let p = project("", &[("m", &model(header))]);
        let error = load_project(p.path()).err().unwrap();
        let expected = "model 'm' sets replace = \"after_tests\", which needs a model that writes";
        assert!(format!("{error:#}").contains(expected), "{error:#}");
    }
}
