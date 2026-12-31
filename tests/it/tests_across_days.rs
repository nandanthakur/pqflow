//! `run --test` with a test that compares models of which this run brought only some up to
//! date: it can't say which side is wrong, so it warns and holds nothing back.

use crate::common::fake_store::FakeStore;
use crate::common::TempProject;
use crate::run_tests::{run, Run};
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeSet;
use std::sync::Arc;

const CONFIG: &str = "output_dir = \"out\"\n[sources]\norders = \"data/orders.csv\"\n\
                      payments = \"data/payments.csv\"\n";
const AGREE: &str = "SELECT o.id FROM stg_orders o LEFT JOIN stg_payments p ON p.id = o.id \
                     WHERE p.id IS NULL";
const FIRST_DAY: &str = "id,euros\n1,10\n";
const BOTH_DAYS: &str = "id,euros\n1,10\n2,20\n";
const REPORT: &str = "SELECT count(*) AS orders FROM stg_orders";

/// The first day is built. `report` reads only the orders, and a test compares both sides.
fn first_day(more: &str) -> TempProject {
    let p = TempProject::new();
    for folder in ["data", "data_tests"] {
        std::fs::create_dir_all(p.path().join(folder)).unwrap();
    }
    p.write("pqflow.toml", &format!("{CONFIG}{more}"));
    p.write("data/orders.csv", FIRST_DAY);
    p.write("data/payments.csv", FIRST_DAY);
    p.write("models/stg_orders.sql", "SELECT id, euros FROM orders");
    p.write("models/stg_payments.sql", "SELECT id, euros FROM payments");
    p.write("models/report.sql", REPORT);
    p.write("data_tests/agree.sql", AGREE);
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    p
}

fn assert_warned(r: &Run, why: &str) {
    assert_eq!(r.test("agree"), "failed", "{}", r.text);
    let why = format!("holds nothing back: {why}");
    assert_eq!(r.test_error("agree"), why);
    assert!(r.text.contains("⚠ sql  agree  1 failing row (warn)"));
    assert!(r.text.contains(&why), "{}", r.text);
    assert_eq!(r.model("stg_orders"), "built");
    assert_eq!(r.model("report"), "built");
}

const OUT_OF_DATE: &str = "reads 'stg_payments', which is not selected and may be out of date";

#[test]
fn a_changed_model_outside_the_selection_makes_it_a_warning() {
    let p = first_day("");
    p.write("data/orders.csv", BOTH_DAYS);
    p.write("data/payments.csv", BOTH_DAYS);
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(r.ok, "{}", r.text);
    assert_warned(&r, OUT_OF_DATE);

    // All of it is of the same day again, and the test decides.
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.test("agree"), "passed");
}

#[test]
fn an_unchanged_model_outside_the_selection_leaves_it_an_error() {
    let p = first_day("");
    p.write("data/orders.csv", BOTH_DAYS);
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("stg_orders"), "tests_failed");
    assert_eq!(r.model("report"), "not_run");
}

/// Its own source is as it was, but a model before it is of the day before.
#[test]
fn a_model_made_from_a_changed_one_counts_as_changed() {
    let p = first_day("");
    p.write("models/raw.sql", "SELECT id, euros FROM payments");
    p.write("models/stg_payments.sql", "SELECT id, euros FROM raw");
    assert!(run(&p, &["--test"]).ok);
    p.write("data/orders.csv", BOTH_DAYS);
    p.write("data/payments.csv", BOTH_DAYS);
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(r.ok, "{}", r.text);
    assert_warned(&r, OUT_OF_DATE);
}

#[test]
fn a_changed_definition_counts_too() {
    let p = first_day("");
    p.write("data/orders.csv", BOTH_DAYS);
    p.write(
        "models/stg_payments.sql",
        "SELECT id, euros * 2 AS euros FROM payments",
    );
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(r.ok, "{}", r.text);
    assert_warned(&r, OUT_OF_DATE);
}

/// Nothing tells whether the rows of a web API have changed.
#[test]
fn a_source_that_cannot_be_measured_counts_as_changed() {
    let p = first_day("");
    let api = "output_dir = \"out\"\n[sources]\norders = \"data/orders.csv\"\n\
               [sources.payments]\ntype = \"http_api\"\nurl = \"http://127.0.0.1:1/payments\"\n\
               columns = { id = \"bigint\", euros = \"bigint\" }\n";
    p.write("pqflow.toml", api);
    p.write("data/orders.csv", BOTH_DAYS);
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(r.ok, "{}", r.text);
    assert_warned(&r, OUT_OF_DATE);
}

#[test]
fn a_relationship_with_a_changed_model_is_a_warning_and_other_checks_decide() {
    let relation = "{ relationships = { table = \"stg_payments\", column = \"id\" } }";
    let p = first_day(&format!("[tests.stg_orders]\nid = [{relation}]\n"));
    std::fs::remove_file(p.path().join("data_tests/agree.sql")).unwrap();
    p.write("data/orders.csv", BOTH_DAYS);
    p.write("data/payments.csv", BOTH_DAYS);
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.test("stg_orders.id relationships"), "failed");
    assert_eq!(r.model("report"), "built");

    let checks = format!("[tests.stg_orders]\nid = [{relation}, \"unique\"]\n");
    p.write("pqflow.toml", &format!("{CONFIG}{checks}"));
    p.write("data/orders.csv", "id,euros\n1,10\n2,20\n2,20\n");
    let r = run(&p, &["--test", "--select", "+report"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("report"), "not_run");
    assert!(r.model_error("stg_orders").contains("unique"));
    assert!(!r.model_error("stg_orders").contains("relationships"));
}

/// The view is about one model, whatever is behind it.
#[test]
fn a_test_of_one_view_decides() {
    let p = first_day("");
    let view = "-- pqflow: materialized=view\n\
                SELECT o.id, p.id AS paid FROM stg_orders o LEFT JOIN stg_payments p ON p.id = o.id";
    p.write("models/both.sql", view);
    p.write(
        "data_tests/agree.sql",
        "SELECT id FROM both WHERE paid IS NULL",
    );
    assert!(run(&p, &["--test"]).ok);
    p.write("data/orders.csv", BOTH_DAYS);
    p.write("data/payments.csv", BOTH_DAYS);
    let r = run(&p, &["--test", "--select", "stg_orders+"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("both"), "tests_failed");
}

#[test]
fn a_source_that_is_down_holds_back_nothing_beside_it() {
    let copy = "[models.report]\npublish = { type = \"file\", path = \"copy.csv\" }\n";
    for jobs in ["1", "4"] {
        let p = first_day(copy);
        std::fs::remove_file(p.path().join("copy.csv")).unwrap();
        std::fs::remove_file(p.path().join("data/payments.csv")).unwrap();
        p.write("data/orders.csv", BOTH_DAYS);
        let r = run(&p, &["--test", "--keep-going", "-j", jobs]);
        assert!(!r.ok, "{}", r.text);
        assert_eq!(r.test("agree"), "not_run");
        assert_eq!(r.model("stg_payments"), "failed");
        assert_eq!(r.model("report"), "built", "{}", r.text);
        assert!(p.path().join("copy.csv").exists(), "{}", r.text);
        let line = "- sql  agree  not run: reads 'stg_payments', which was not built";
        assert!(r.text.contains(line), "{}", r.text);
        assert!(r.text.contains("1 model failed"), "{}", r.text);
    }
}

/// `replace = "after_tests"` goes by the same rule.
#[test]
fn a_new_output_is_not_rejected_for_a_changed_model() {
    let p = first_day("");
    let model = "-- pqflow: replace=after_tests\nSELECT o.id, p.euros FROM stg_orders o \
                 LEFT JOIN stg_payments p ON p.id = o.id";
    p.write("models/report.sql", model);
    p.write(
        "data_tests/agree.sql",
        "SELECT r.id FROM report r LEFT JOIN stg_payments p ON p.id = r.id WHERE p.id IS NULL",
    );
    assert!(run(&p, &["--test"]).ok);
    p.write("data/orders.csv", BOTH_DAYS);
    p.write("data/payments.csv", BOTH_DAYS);
    let args = ["--test", "--select", "stg_orders+"];
    let r = run(&p, &args);
    assert!(r.ok, "{}", r.text);
    assert_warned(&r, OUT_OF_DATE);

    assert!(run(&p, &["--test"]).ok);
    p.write("data/orders.csv", "id,euros\n1,10\n2,20\n3,30\n");
    let r = run(&p, &args);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("report"), "tests_failed", "{}", r.text);
}

/// The run opens no source of a model outside the selection, and still sees its files.
#[tokio::test]
async fn files_in_a_bucket_tell_whether_a_model_is_out_of_date() {
    let p = first_day("");
    let store = Arc::new(FakeStore::default());
    use_store(Scheme::S3, "across-days", store.clone());
    let payments = ObjectPath::from("payments.csv");
    let put = |text: &str| store.put(&payments, text.as_bytes().to_vec().into());
    put(FIRST_DAY).await.unwrap();
    let config = CONFIG.replace("data/payments.csv", "s3://across-days/payments.csv");
    p.write("pqflow.toml", &config);
    let names = ["stg_orders", "report"].map(str::to_string);
    let selected = BTreeSet::from(names);
    let run = async |selected| {
        let loaded = load_project(p.path()).unwrap();
        let options = RunOptions {
            selected,
            skip_up_to_date: true,
            test: true,
            ..RunOptions::default()
        };
        runner::run_with(&Work::on(&loaded), &options).await
    };
    run(None).await.unwrap();

    p.write("data/orders.csv", BOTH_DAYS);
    let error = run(Some(&selected)).await.unwrap_err();
    assert!(format!("{error:#}").contains("1 of 1 tests failed"));

    put(BOTH_DAYS).await.unwrap();
    let stats = run(Some(&selected)).await.unwrap();
    assert_eq!(stats.len(), 1, "only the report was left to build");
}
