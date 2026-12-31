//! `pqflow run --keep-going`: a source or a model that fails holds back only what reads it.

use crate::common::TempProject;
use serde_json::Value;
use std::collections::BTreeMap;
use std::process::{Command, Output};

/// `orders` is there and `invoices` isn't, until a test writes it.
const CONFIG: &str = "output_dir = \"out\"\n[sources]\norders = \"orders.csv\"\n\
                      invoices = \"invoices.csv\"\n";

fn project(models: &[(&str, &str)], more: &str) -> TempProject {
    let p = TempProject::new();
    p.write("pqflow.toml", &format!("{CONFIG}{more}"));
    p.write("orders.csv", "id,note\n1,a\n");
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

fn cli(p: &TempProject, args: &[&str]) -> Output {
    let results = p.path().join("results.json");
    let args = args.iter().copied();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.arg("-p").arg(p.path()).args(args);
    command.arg("--results").arg(results).output().unwrap()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

/// What the last run did with each model.
fn statuses(p: &TempProject) -> BTreeMap<String, String> {
    let models = results(p)["models"].as_array().unwrap().clone();
    let text = |value: &Value| value.as_str().unwrap().to_string();
    let models = models.iter();
    models
        .map(|m| (text(&m["name"]), text(&m["status"])))
        .collect()
}

fn results(p: &TempProject) -> Value {
    let text = std::fs::read_to_string(p.path().join("results.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn expect(p: &TempProject, expected: &[(&str, &str)]) {
    let expected = expected.iter();
    let expected: BTreeMap<_, _> = expected
        .map(|(name, status)| (name.to_string(), status.to_string()))
        .collect();
    assert_eq!(statuses(p), expected);
}

const GRAPH: &[(&str, &str)] = &[
    ("a_invoices", "SELECT id FROM invoices"),
    ("b_orders", "SELECT id FROM orders"),
    (
        "c_both",
        "SELECT o.id FROM b_orders o JOIN a_invoices i ON o.id = i.id",
    ),
    ("d_last", "SELECT id FROM c_both"),
    ("e_report", "SELECT id FROM b_orders"),
];

#[test]
fn a_source_that_is_down_holds_back_only_what_reads_it() {
    for jobs in ["1", "4"] {
        let p = project(GRAPH, "");
        let o = cli(&p, &["run", "--keep-going", "-j", jobs]);
        assert_eq!(o.status.code(), Some(1));
        let error = stderr(&o);
        assert!(error.contains("1 model failed; not built because of that: c_both, d_last"));
        assert!(error.contains("source 'invoices' not found"), "{error}");
        expect(
            &p,
            &[
                ("a_invoices", "failed"),
                ("b_orders", "built"),
                ("c_both", "not_run"),
                ("d_last", "not_run"),
                ("e_report", "built"),
            ],
        );
        let results = results(&p);
        assert_eq!(results["error_kind"], "source_unavailable");
        assert_eq!(
            results["models"][2]["error"],
            "reads 'a_invoices', which failed"
        );
        assert_eq!(
            results["models"][3]["error"],
            "reads 'c_both', which was not built"
        );
        assert_eq!(results["models"][3]["error_kind"], "source_unavailable");

        // The next run builds what is left, and nothing twice.
        p.write("invoices.csv", "id\n1\n");
        let o = cli(&p, &["run", "--keep-going", "-j", jobs]);
        assert!(o.status.success(), "{}", stderr(&o));
        expect(
            &p,
            &[
                ("a_invoices", "built"),
                ("b_orders", "skipped"),
                ("c_both", "built"),
                ("d_last", "built"),
                ("e_report", "skipped"),
            ],
        );
    }
}

/// `b_orders` is built while `c_both` isn't, so its new rows must still reach `c_both`.
#[test]
fn what_was_left_out_gets_the_rows_that_it_missed() {
    let p = project(GRAPH, "");
    p.write("invoices.csv", "id\n1\n2\n");
    assert!(cli(&p, &["run"]).status.success());
    let invoices = std::fs::read(p.path().join("invoices.csv")).unwrap();
    std::fs::rename(p.path().join("invoices.csv"), p.path().join("away")).unwrap();
    p.write("orders.csv", "id,note\n1,a\n2,b\n");
    assert!(!cli(&p, &["run", "--keep-going"]).status.success());
    std::fs::rename(p.path().join("away"), p.path().join("invoices.csv")).unwrap();
    assert_eq!(
        std::fs::read(p.path().join("invoices.csv")).unwrap(),
        invoices
    );
    assert!(cli(&p, &["run"]).status.success());
    expect(
        &p,
        &[
            ("a_invoices", "skipped"),
            ("b_orders", "skipped"),
            ("c_both", "built"),
            ("d_last", "built"),
            ("e_report", "skipped"),
        ],
    );
}

#[test]
fn a_model_that_fails_holds_back_only_what_reads_it() {
    let models = [
        ("a_bad", "SELECT CAST(note AS BIGINT) AS id FROM orders"),
        ("b_wrong", "SELECT nothing FROM orders"),
        ("c_reads", "SELECT id FROM a_bad"),
        ("d_good", "SELECT id FROM orders"),
        ("e_later", "SELECT id FROM d_good"),
    ];
    let p = project(&models, "");
    let o = cli(&p, &["run", "--keep-going", "-j", "1"]);
    let error = stderr(&o);
    assert!(error.contains("2 models failed; not built because of that: c_reads"));
    assert!(
        error.contains("\na_bad: ") && error.contains("\nb_wrong: "),
        "{error}"
    );
    expect(
        &p,
        &[
            ("a_bad", "failed"),
            ("b_wrong", "failed"),
            ("c_reads", "not_run"),
            ("d_good", "built"),
            ("e_later", "built"),
        ],
    );
}

#[test]
fn views_pass_on_what_failed() {
    let view = "-- pqflow: materialized=view\n";
    let through = format!("{view}SELECT id FROM invoices");
    let models = [
        ("a_view", through.as_str()),
        ("b_reads", "SELECT id FROM a_view"),
        ("c_good", "SELECT id FROM orders"),
    ];
    let p = project(&models, "");
    assert!(!cli(&p, &["run", "--keep-going"]).status.success());
    expect(
        &p,
        &[
            ("a_view", "failed"),
            ("b_reads", "not_run"),
            ("c_good", "built"),
        ],
    );
    // One that isn't selected is only read, so the model that does fails.
    let o = cli(&p, &["run", "--keep-going", "--select", "b_reads"]);
    assert!(
        stderr(&o).contains("source 'invoices' not found"),
        "{}",
        stderr(&o)
    );
    expect(&p, &[("b_reads", "failed")]);
}

#[test]
fn tests_and_publishes_of_the_others_go_on() {
    let more = "[models.b_orders]\npublish = { type = \"file\", path = \"copy.csv\" }\n\
                [tests.b_orders]\nid = [\"not_null\"]\n[tests.c_both]\nid = [\"not_null\"]\n";
    let p = project(GRAPH, more);
    let o = cli(&p, &["run", "--keep-going", "--test"]);
    assert!(stderr(&o).contains("1 model failed"), "{}", stderr(&o));
    let results = results(&p);
    let tests: Vec<_> = results["tests"].as_array().unwrap().iter().collect();
    let status = |name: &str| {
        let found = tests
            .iter()
            .find(|t| t["name"].as_str().unwrap().contains(name));
        found.unwrap()["status"].as_str().unwrap().to_string()
    };
    assert_eq!(status("b_orders"), "passed");
    assert_eq!(status("c_both"), "not_run");
    assert!(p.path().join("copy.csv").exists());
}

#[test]
fn without_it_the_first_failure_is_the_last_thing_that_starts() {
    let p = project(GRAPH, "");
    let o = cli(&p, &["run", "-j", "1"]);
    assert!(!o.status.success());
    assert!(statuses(&p).values().all(|status| status == "not_run"));
}
