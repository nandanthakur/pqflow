//! `pqflow run --test`: a model that fails a test is not published, and the models that
//! read it are not built. That a table on a server keeps its rows is in `publish.rs`.

use crate::common::TempProject;
use pqflow::internals::watch::{step_with, Snapshot};
use pqflow::internals::Loading;
use serde_json::Value;
use std::process::Command;

const SOURCES: &str = "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n";
const NOT_NULL: &str = "[tests.a]\nid = [\"not_null\"]\n";
const WITH_NULL: &str = "id,n\n1,10\n,20\n";
const WITHOUT_NULL: &str = "id,n\n1,10\n2,20\n";

/// A project with the CSV source `t`, which has one NULL `id`.
pub(crate) fn project(toml: &str, models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    std::fs::create_dir_all(p.path().join("data_tests")).unwrap();
    p.write("data/t.csv", WITH_NULL);
    p.write("pqflow.toml", &format!("{SOURCES}{toml}"));
    for (name, sql) in models {
        p.write(&format!("models/{name}.sql"), sql);
    }
    p
}

pub(crate) struct Run {
    pub(crate) ok: bool,
    pub(crate) text: String,
    doc: Value,
}

impl Run {
    fn entry<'a>(&'a self, list: &str, name: &str) -> &'a Value {
        let entries = self.doc[list].as_array().unwrap();
        entries
            .iter()
            .find(|e| e["name"] == name)
            .unwrap_or_else(|| panic!("no {name} in {list}: {}", self.doc))
    }

    pub(crate) fn model(&self, name: &str) -> &str {
        self.entry("models", name)["status"].as_str().unwrap()
    }

    pub(crate) fn model_error(&self, name: &str) -> &str {
        self.entry("models", name)["error"]
            .as_str()
            .unwrap_or_default()
    }

    pub(crate) fn test(&self, name: &str) -> &str {
        self.entry("tests", name)["status"].as_str().unwrap()
    }

    pub(crate) fn test_error(&self, name: &str) -> &str {
        self.entry("tests", name)["error"]
            .as_str()
            .unwrap_or_default()
    }
}

pub(crate) fn run(p: &TempProject, args: &[&str]) -> Run {
    let results = p.path().join("results.json");
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .env("BI_DB_URL", "postgres://bob:hunter2@127.0.0.1:1/shop")
        .arg("-p")
        .arg(p.path())
        .args(["run", "--results", results.to_str().unwrap()])
        .args(args)
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc = std::fs::read_to_string(&results).unwrap_or_else(|e| panic!("{e}: {text}"));
    Run {
        ok: out.status.success(),
        text,
        doc: serde_json::from_str(&doc).unwrap(),
    }
}

pub(crate) fn is_built(p: &TempProject, name: &str) -> bool {
    p.path().join(format!("out/{name}.parquet")).exists()
}

const CHAIN: [(&str, &str); 4] = [
    ("a", "SELECT * FROM t"),
    ("b", "SELECT * FROM a"),
    ("c", "SELECT * FROM b"),
    ("other", "SELECT n FROM t"),
];

#[test]
fn a_failing_check_stops_the_models_that_read_it_and_no_others() {
    let mut models = CHAIN.to_vec();
    models.push(("other_reader", "SELECT * FROM other"));
    let p = project(&format!("{NOT_NULL}n = [\"not_null\"]\n"), &models);
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    for (name, status) in [
        ("a", "tests_failed"),
        ("b", "not_run"),
        ("c", "not_run"),
        ("other", "built"),
        ("other_reader", "built"),
    ] {
        assert_eq!(r.model(name), status, "{name}: {}", r.text);
        assert_eq!(is_built(&p, name), status != "not_run", "{name}");
    }
    assert_eq!(r.entry("models", "a")["rows"], 2);
    assert!(r.entry("models", "a")["bytes"].as_u64().unwrap() > 0);
    assert_eq!(
        r.model_error("a"),
        "not_null test on a.id: 1 failing row",
        "{}",
        r.doc
    );
    assert_eq!(r.model_error("b"), "reads 'a', which failed its tests");
    assert_eq!(r.model_error("c"), "reads 'b', which was held back");

    assert_eq!(r.test("a.id not_null"), "failed");
    assert_eq!(r.entry("tests", "a.id not_null")["failing_rows"], 1);
    assert_eq!(r.entry("tests", "a.id not_null")["kind"], "column");
    assert_eq!(r.test("a.n not_null"), "passed");
    assert_eq!(r.doc["success"], false);

    for wants in [
        "✗ not_null  a.id  1 failing row",
        "SELECT * FROM \"a\" WHERE \"id\" IS NULL",
        "- b             not built: reads 'a', which failed its tests",
        "tests: 1 passed, 1 failed",
        "done: 3 models",
        "1 of 2 tests failed",
    ] {
        assert!(r.text.contains(wants), "{wants}: {}", r.text);
    }
    assert!(!r.text.contains("✓ not_null"), "{}", r.text);
}

#[test]
fn a_run_without_the_flag_tests_nothing() {
    let p = project(NOT_NULL, &CHAIN);
    let r = run(&p, &[]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.model("c"), "built");
    assert!(r.doc.get("tests").is_none(), "{}", r.doc);
    assert!(!r.text.contains("tests"), "{}", r.text);
}

#[test]
fn a_warning_stops_nothing() {
    let p = project(
        "[tests.a]\nid = [{ check = \"not_null\", severity = \"warn\" }]\n",
        &CHAIN,
    );
    p.write(
        "data_tests/twenty.sql",
        "-- pqflow: severity=warn\nSELECT * FROM b WHERE n = 20",
    );
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.model("c"), "built");
    assert_eq!(r.test("a.id not_null"), "failed");
    for wants in [
        "⚠ not_null  a.id  1 failing row (warn)",
        "⚠ sql  twenty  1 failing row (warn)",
        "tests: 0 passed, 2 warnings",
    ] {
        assert!(r.text.contains(wants), "{wants}: {}", r.text);
    }
}

#[test]
fn a_model_stays_blocked_until_it_passes() {
    let p = project(NOT_NULL, &CHAIN);
    assert!(!run(&p, &["--test"]).ok);

    // Nothing changed, so `a` is not built again; its tests run all the same.
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    assert!(
        r.text.contains("- a") && r.text.contains("up to date"),
        "{}",
        r.text
    );
    assert_eq!(r.model("a"), "tests_failed");
    assert_eq!(r.model("b"), "not_run");
    assert!(!is_built(&p, "b"));

    p.write("data/t.csv", WITHOUT_NULL);
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.model("c"), "built");

    // Up to date and passing: tested, not built.
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.model("a"), "skipped");
    assert_eq!(r.test("a.id not_null"), "passed");
}

#[test]
fn a_plain_run_after_a_failure_builds_what_was_blocked() {
    let p = project(NOT_NULL, &CHAIN);
    assert!(!run(&p, &["--test"]).ok);
    let r = run(&p, &[]);
    assert!(r.ok, "{}", r.text);
    assert_eq!(r.model("a"), "skipped");
    assert_eq!(r.model("c"), "built");
}

/// A model that was up to date when the one it reads fails keeps its old output.
#[test]
fn a_blocked_model_keeps_its_old_output() {
    let p = project(NOT_NULL, &CHAIN);
    p.write("data/t.csv", WITHOUT_NULL);
    assert!(run(&p, &["--test"]).ok);
    let before = std::fs::read(p.path().join("out/b.parquet")).unwrap();

    p.write("data/t.csv", "id,n\n,1\n,2\n,3\n");
    let r = run(&p, &["--test"]);
    assert_eq!(r.model("a"), "tests_failed");
    assert_eq!(r.model("b"), "not_run");
    assert_eq!(
        std::fs::read(p.path().join("out/b.parquet")).unwrap(),
        before
    );
}

#[test]
fn a_test_waits_for_the_last_model_it_reads() {
    let p = project("", &CHAIN);
    p.write("models/beside_b.sql", "SELECT * FROM a");
    p.write("models/after.sql", "SELECT * FROM beside_b");
    p.write(
        "data_tests/same_rows.sql",
        "SELECT * FROM a JOIN b ON a.n = b.n",
    );
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    for (name, status) in [
        ("a", "tests_failed"),
        ("b", "tests_failed"),
        ("c", "not_run"),
        // Built before the test could run.
        ("beside_b", "built"),
        // Its input was made from rows that failed.
        ("after", "not_run"),
        ("other", "built"),
    ] {
        assert_eq!(r.model(name), status, "{name}: {}", r.text);
    }
    assert_eq!(r.model_error("a"), "SQL test 'same_rows': 2 failing rows");
    assert!(
        r.text.contains("✗ sql  same_rows  2 failing rows"),
        "{}",
        r.text
    );
}

#[test]
fn a_relationship_waits_for_its_target_and_blocks_both() {
    let p = project(
        "[tests.a]\nn = [{ relationships = { table = \"z\", column = \"n\" } }]\n",
        &[
            ("a", "SELECT * FROM t"),
            ("y", "SELECT * FROM t"),
            ("z", "SELECT * FROM y WHERE n = 10"),
            ("reads_z", "SELECT * FROM z"),
        ],
    );
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.entry("tests", "a.n relationships")["failing_rows"], 1);
    assert_eq!(r.model("a"), "tests_failed", "{}", r.text);
    assert_eq!(r.model("z"), "tests_failed");
    assert_eq!(r.model("y"), "built");
    assert_eq!(r.model("reads_z"), "not_run");
}

#[test]
fn a_test_of_a_view_blocks_the_view_and_the_table_behind_it() {
    let p = project(
        "",
        &[
            ("a", "SELECT * FROM t"),
            ("v", "-- pqflow: materialized=view\nSELECT * FROM a"),
            ("reads_v", "SELECT * FROM v"),
            ("reads_a", "SELECT * FROM a"),
            ("last", "SELECT * FROM reads_a"),
        ],
    );
    p.write("data_tests/no_null.sql", "SELECT * FROM v WHERE id IS NULL");
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("a"), "tests_failed", "{}", r.text);
    assert_eq!(r.model("v"), "tests_failed");
    assert_eq!(r.model("reads_v"), "not_run");
    assert_eq!(r.model("last"), "not_run");
}

#[test]
fn only_the_tests_of_the_selected_models_run() {
    let p = project(
        &format!("{NOT_NULL}[tests.other]\nn = [\"unique\"]\n[tests.t]\nn = [\"not_null\"]\n"),
        &CHAIN,
    );
    p.write("data_tests/with_b.sql", "SELECT * FROM other, b");
    let r = run(&p, &["--test", "--select", "other"]);
    assert!(r.ok, "{}", r.text);
    let tests = r.doc["tests"].as_array().unwrap();
    assert_eq!(tests.len(), 3, "{}", r.doc);
    assert_eq!(r.test("other.n unique"), "passed");
    // The source that `other` reads.
    assert_eq!(r.test("t.n not_null"), "passed");
    // `b` isn't selected and was never built: said, and nothing is blocked.
    assert_eq!(r.test("with_b"), "not_run");
    let why = "reads 'b', which is not selected and has not been built";
    assert_eq!(r.entry("tests", "with_b")["error"], why);
    assert_eq!(r.model("other"), "built");
    assert!(
        r.text.contains(&format!("- sql  with_b  not run: {why}")),
        "{}",
        r.text
    );
    assert!(r.text.contains("tests: 2 passed, 1 not run"), "{}", r.text);
}

/// The unselected model is read from the output it has.
#[test]
fn a_test_reads_an_unselected_model_that_is_built() {
    let p = project("", &CHAIN);
    assert!(run(&p, &[]).ok);
    p.write(
        "data_tests/with_b.sql",
        "SELECT * FROM other JOIN b ON other.n = b.n",
    );
    let r = run(&p, &["--test", "--select", "other"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("other"), "tests_failed");
}

#[test]
fn a_test_that_cannot_run_blocks_like_a_failure() {
    let p = project("[tests.a]\nmissing = [\"unique\"]\n", &CHAIN);
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("a"), "tests_failed", "{}", r.text);
    assert_eq!(r.model("b"), "not_run");
    let test = r.entry("tests", "a.missing unique");
    assert_eq!(test["status"], "failed");
    assert!(test["failing_rows"].is_null());
    assert!(test["error"].as_str().unwrap().contains("missing"));
    assert!(
        r.text.contains("✗ unique  a.missing  could not run"),
        "{}",
        r.text
    );
}

/// No model reads the source, so only the test opens it.
#[test]
fn a_test_opens_the_sources_it_reads() {
    let toml = "extra = \"data/extra.csv\"\n";
    let p = project(toml, &CHAIN);
    p.write("data/extra.csv", "n\n10\n");
    p.write(
        "data_tests/in_extra.sql",
        "SELECT * FROM a WHERE n NOT IN (SELECT n FROM extra) AND n <> 20",
    );
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);

    std::fs::remove_file(p.path().join("data/extra.csv")).unwrap();
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    assert!(r.text.contains("source 'extra' not found"), "{}", r.text);
    assert_eq!(r.model("a"), "tests_failed");
}

/// pqflow can't tell which models such a test is about, so it could block none of them.
#[test]
fn a_test_that_cannot_be_read_stops_the_run_before_it_builds() {
    for (toml, file, wants) in [
        ("", "SELEC 1", "data_tests/broken.sql"),
        (
            "",
            "-- pqflow: severity=wrn\nSELECT * FROM a",
            "severity must be",
        ),
        (
            "[tests.aa]\nid = [\"unique\"]\n",
            "SELECT * FROM a WHERE n < 0",
            "tests name 'aa'",
        ),
    ] {
        let p = project(toml, &CHAIN);
        p.write("data_tests/broken.sql", file);
        let r = run(&p, &["--test"]);
        assert!(!r.ok && r.text.contains(wants), "{wants}: {}", r.text);
        assert!(!is_built(&p, "a"), "{wants}");
        assert_eq!(r.model("a"), "not_run");
    }
}

#[test]
fn a_test_of_a_model_that_was_not_built_does_not_run() {
    let p = project(NOT_NULL, &CHAIN);
    p.write("data_tests/both.sql", "SELECT * FROM other, c WHERE false");
    let r = run(&p, &["--test"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.test("both"), "not_run", "{}", r.text);
    assert_eq!(
        r.entry("tests", "both")["error"],
        "reads 'c', which was not built"
    );
    assert_eq!(r.model("other"), "built");
    // `other` was built, and nobody tested it against `c`.
    let line = "- sql  both  not run: reads 'c', which was not built";
    assert!(r.text.contains(line), "{}", r.text);
}

/// The run ends with the stage, as it does without `--test`.
#[test]
fn a_failed_build_still_tests_what_was_built() {
    let p = project(
        NOT_NULL,
        &[
            ("a", "SELECT * FROM t"),
            ("bad", "SELECT CAST('x' AS INT) / n AS n FROM t"),
        ],
    );
    let r = run(&p, &["--test", "-j", "1"]);
    assert!(!r.ok, "{}", r.text);
    assert_eq!(r.model("bad"), "failed", "{}", r.text);
    assert_eq!(r.model("a"), "tests_failed", "{}", r.text);
    let error = r.doc["error"].as_str().unwrap();
    assert!(
        error.contains("'bad'") && error.contains("1 of 1 tests failed"),
        "{error}"
    );
}

#[test]
fn a_variable_is_bound_in_a_test_and_not_called_unused() {
    let p = project("[vars]\nlimit = 100\n", &CHAIN);
    p.write("data_tests/over.sql", "SELECT * FROM a WHERE n > $limit");
    let r = run(&p, &["--test"]);
    assert!(r.ok, "{}", r.text);
    let r = run(&p, &["--test", "--vars", "limit=15"]);
    assert!(!r.ok && !r.text.contains("warning"), "{}", r.text);
    // Without the flag no test uses it.
    let r = run(&p, &["--vars", "limit=15"]);
    assert!(r.text.contains("'limit' is not used"), "{}", r.text);
}

#[tokio::test]
async fn watch_tests_what_it_builds() {
    let p = project(NOT_NULL, &CHAIN);
    let (seen, ran) = step_with(&Loading::of(p.path()), &Snapshot::new(), 0, true).await;
    let error = format!("{:#}", ran.unwrap().unwrap_err());
    assert!(error.contains("1 of 1 tests failed"), "{error}");
    assert!(!is_built(&p, "b"));

    p.write("models/a.sql", "SELECT * FROM t WHERE id IS NOT NULL");
    let (_, ran) = step_with(&Loading::of(p.path()), &seen, 0, true).await;
    ran.unwrap().unwrap();
    assert!(is_built(&p, "c"));
}

/// Nothing listens where these publish, so an attempt is an error that names the table.
#[cfg(feature = "postgres")]
mod publishing {
    use super::*;

    fn publish(models: &[&str]) -> String {
        let table = |m: &&str| {
            format!(
                "[models.{m}]\npublish = {{ type = \"postgres\", \
                 connection = \"${{BI_DB_URL}}\", table = \"bi.{m}\" }}\n"
            )
        };
        models.iter().map(table).collect()
    }

    fn tried(r: &Run, model: &str) -> bool {
        r.text
            .contains(&format!("publishing model '{model}' to the table"))
    }

    #[test]
    fn a_model_that_fails_is_not_published() {
        let p = project(&format!("{NOT_NULL}{}", publish(&["a", "other"])), &CHAIN);
        for _ in 0..2 {
            // The second time `a` is up to date and its publish still pending.
            let r = run(&p, &["--test"]);
            assert!(!tried(&r, "a") && tried(&r, "other"), "{}", r.text);
            assert_eq!(r.model("a"), "tests_failed");
        }
        assert!(tried(&run(&p, &[]), "a"));
    }

    #[test]
    fn a_model_waits_for_a_test_that_reads_a_later_one() {
        let p = project(&publish(&["a", "beside_b"]), &CHAIN);
        p.write("models/beside_b.sql", "SELECT * FROM a");
        p.write(
            "data_tests/a_and_c.sql",
            "SELECT * FROM a JOIN c ON a.n = c.n",
        );
        let r = run(&p, &["--test"]);
        assert!(!tried(&r, "a") && !tried(&r, "beside_b"), "{}", r.text);
        assert_eq!(r.model("beside_b"), "built");
        let warning = r.entry("models", "beside_b")["warning"].as_str().unwrap();
        assert_eq!(warning, "not published: reads 'a', which failed its tests");
        assert!(
            r.text.contains(&format!("- beside_b  {warning}")),
            "{}",
            r.text
        );

        p.write("data_tests/a_and_c.sql", "SELECT * FROM a, c WHERE false");
        let r = run(&p, &["--test"]);
        assert!(tried(&r, "a") && tried(&r, "beside_b"), "{}", r.text);
    }

    #[test]
    fn a_model_whose_test_did_not_run_is_published() {
        let p = project(&format!("{NOT_NULL}{}", publish(&["other"])), &CHAIN);
        p.write("data_tests/both.sql", "SELECT * FROM other, c WHERE false");
        let r = run(&p, &["--test"]);
        assert!(tried(&r, "other"), "{}", r.text);
        assert_eq!(r.test("both"), "not_run");
    }

    #[test]
    fn a_run_that_ends_early_says_what_it_did_not_publish() {
        let p = project(
            &publish(&["a"]),
            &[
                ("a", "SELECT * FROM t"),
                ("b", "SELECT CAST('x' AS INT) / n AS n FROM a"),
                ("c", "SELECT * FROM b"),
            ],
        );
        p.write("data_tests/a_and_c.sql", "SELECT * FROM a, c WHERE false");
        let r = run(&p, &["--test"]);
        assert!(!r.ok && !tried(&r, "a"), "{}", r.text);
        assert_eq!(
            r.entry("models", "a")["warning"],
            "not published: the run ended before its tests did"
        );
    }
}

/// DataFusion registers `Top` as `top`.
#[test]
fn checks_read_a_model_with_a_capital_letter() {
    let toml = "[tests.Top]\nid = [\"not_null\", \"unique\", { accepted_values = [\"1\"] }, \
                { relationships = { table = \"Top\", column = \"n\" } }]\n";
    for materialized in ["table", "view"] {
        let header = format!("-- pqflow: materialized={materialized}\n");
        let good = format!("{header}SELECT 1 AS id, 1 AS n");
        let p = project(toml, &[("Top", &good)]);
        let r = run(&p, &["--test"]);
        assert!(r.ok, "{materialized}: {}", r.text);
        for check in ["not_null", "unique", "accepted_values", "relationships"] {
            assert_eq!(r.test(&format!("Top.id {check}")), "passed", "{}", r.text);
        }

        let bad = "SELECT * FROM (VALUES (7, 1), (7, 1), (NULL, 1)) AS t(id, n)";
        p.write("models/Top.sql", &format!("{header}{bad}"));
        let r = run(&p, &["--test"]);
        assert!(!r.ok, "{materialized}: {}", r.text);
        for check in ["not_null", "unique", "accepted_values", "relationships"] {
            let entry = r.entry("tests", &format!("Top.id {check}"));
            assert_eq!(entry["failing_rows"], 1, "{}", r.text);
        }
    }
}
