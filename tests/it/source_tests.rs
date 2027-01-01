//! `pqflow run --test` checks a source before a model reads it: what reads one that fails
//! isn't built.

use crate::common::TempProject;
use crate::run_tests::{is_built, project, run};

const NOT_NULL: &str = "[tests.t]\nid = [\"not_null\"]\n";
/// `a` and `c` read the source, `c` through a view. `other` reads nothing of it.
const MODELS: [(&str, &str); 4] = [
    ("a", "SELECT id FROM t"),
    ("v", "-- pqflow: materialized=view\nSELECT id FROM t"),
    ("c", "SELECT count(*) AS n FROM v"),
    ("other", "SELECT 1 AS n"),
];

#[test]
fn a_renamed_column_stops_the_run_before_a_model_reads_it() {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data/tickets")).unwrap();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\ntickets = { path = \"data/tickets\", format = \"json\" }\n\
         [tests.tickets.columns]\nid = \"bigint\"\nminutes = \"bigint\"\n",
    );
    p.write("models/total.sql", "SELECT sum(minutes) AS m FROM tickets");
    p.write("data/tickets/1.json", r#"{"id": 1, "minutes": 30}"#);
    let first = run(&p, &["--test"]);
    assert!(first.ok, "{}", first.text);
    assert_eq!(first.test("tickets columns"), "passed");

    p.write("data/tickets/2.json", r#"{"id": 2, "duration": 45}"#);
    let second = run(&p, &["--test"]);
    assert!(!second.ok, "{}", second.text);
    assert!(
        second.text.contains("duration is not expected"),
        "{}",
        second.text
    );
    assert_eq!(second.model("total"), "not_run", "{}", second.text);

    // The old output and its entry are still there, so the next run tries again.
    let third = run(&p, &["--test"]);
    assert_eq!(third.model("total"), "not_run", "{}", third.text);
    p.write("data/tickets/2.json", r#"{"id": 2, "minutes": 45}"#);
    let fixed = run(&p, &["--test"]);
    assert!(fixed.ok, "{}", fixed.text);
    assert_eq!(fixed.model("total"), "built");
}

#[test]
fn what_reads_a_source_that_fails_is_not_built() {
    let sql_test = ("no_gaps", "SELECT * FROM t WHERE id IS NULL");
    for name in ["t.id not_null", sql_test.0] {
        let is_sql = name == sql_test.0;
        let p = project(if is_sql { "" } else { NOT_NULL }, &MODELS);
        if is_sql {
            p.write("data_tests/no_gaps.sql", sql_test.1);
        }
        let ran = run(&p, &["--test"]);
        assert!(!ran.ok, "{}", ran.text);
        assert_eq!(ran.test(name), "failed");
        for (model, why) in [
            ("a", "reads 't', which failed its tests"),
            ("v", "reads 't', which failed its tests"),
            ("c", "reads 'v', which was held back"),
        ] {
            assert_eq!(ran.model(model), "not_run", "{}", ran.text);
            assert_eq!(ran.model_error(model), why);
            assert!(!is_built(&p, model), "{model}");
        }
        assert!(is_built(&p, "other"), "{}", ran.text);

        p.write("data/t.csv", "id,n\n1,10\n2,20\n");
        let fixed = run(&p, &["--test"]);
        assert!(fixed.ok && is_built(&p, "c"), "{}", fixed.text);
    }
}

#[test]
fn a_warning_holds_nothing_back() {
    let warns = "[tests.t]\nid = [{ check = \"not_null\", severity = \"warn\" }]\n";
    let p = project(warns, &MODELS);
    let ran = run(&p, &["--test"]);
    assert!(ran.ok && is_built(&p, "a"), "{}", ran.text);
    assert!(ran.text.contains("(warn)"), "{}", ran.text);
}

#[test]
fn a_plain_run_and_test_sources_false_leave_them_out() {
    let p = project(NOT_NULL, &MODELS);
    let plain = run(&p, &[]);
    assert!(plain.ok && is_built(&p, "a"), "{}", plain.text);
    // Built by a run without tests, the models are up to date. Their source is tested all the same.
    assert!(!run(&p, &["--test"]).ok);

    let p = project("", &MODELS);
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write(
        "pqflow.toml",
        &format!("test_sources = false\n{config}{NOT_NULL}"),
    );
    let ran = run(&p, &["--test"]);
    assert!(ran.ok && is_built(&p, "a"), "{}", ran.text);
    assert!(!ran.text.contains("not_null"), "{}", ran.text);
}

#[test]
fn only_the_sources_of_the_selected_models_are_tested() {
    let p = project(NOT_NULL, &MODELS);
    let other = run(&p, &["--test", "--select", "other"]);
    assert!(other.ok, "{}", other.text);
    // Through a view that isn't selected.
    let behind = run(&p, &["--test", "--select", "c"]);
    assert_eq!(behind.test("t.id not_null"), "failed");
    assert_eq!(behind.model("c"), "not_run", "{}", behind.text);
}

/// The models have the error of the source. The test has nothing to say.
#[test]
fn the_tests_of_a_source_that_is_not_there_do_not_run() {
    let p = project(NOT_NULL, &MODELS);
    std::fs::remove_file(p.path().join("data/t.csv")).unwrap();
    let ran = run(&p, &["--test", "--keep-going"]);
    assert!(!ran.ok, "{}", ran.text);
    assert_eq!(ran.test("t.id not_null"), "not_run", "{}", ran.text);
    assert_eq!(ran.model("a"), "failed", "{}", ran.text);
    assert!(is_built(&p, "other"), "{}", ran.text);
}
