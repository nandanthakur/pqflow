//! The checks `range` and `pattern`, and a table's expected `columns`.

use crate::common::TempProject;
use pqflow::internals::config::Config;
use serde_json::{json, Value};
use std::process::Command;

const MODEL: &str = "SELECT id, amount, CAST(amount AS DECIMAL(10, 2)) AS price, code, \
     CAST(day AS DATE) AS day \
     FROM (VALUES (1, 0.0, 'SE', '2026-01-01'), (2, 9.5, 'dk', '2026-06-30'), \
     (3, 10.0, 'NO1', '2027-01-01'), (4, NULL, NULL, NULL)) AS t(id, amount, code, day)";

fn project(tests: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\n{tests}"),
    );
    p.write("models/m.sql", MODEL);
    p.write("models/reader.sql", "SELECT id FROM m");
    p
}

/// Whether it exits 0, what it prints, and the `tests` of its results file.
fn pqflow(p: &TempProject, args: &[&str]) -> (bool, String, Value) {
    let results = p.path().join("results.json");
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args(args)
        .arg("--results")
        .arg(&results)
        .current_dir(p.path())
        .output()
        .unwrap();
    let text = [o.stdout, o.stderr].map(|b| String::from_utf8(b).unwrap());
    let doc = std::fs::read_to_string(results).unwrap_or("{}".into());
    let doc: Value = serde_json::from_str(&doc).unwrap();
    (o.status.success(), text.concat(), doc["tests"].clone())
}

fn built(tests: &str) -> TempProject {
    let p = project(tests);
    let (ok, text, _) = pqflow(&p, &["run"]);
    assert!(ok, "{text}");
    p
}

#[test]
fn values_are_checked_and_the_ends_of_a_range_belong_to_it() {
    for (check, failing) in [
        ("amount = [{ range = { min = 0, max = 10 } }]", 0),
        ("amount = [{ range = { min = 0.5 } }]", 1),
        ("amount = [{ range = { max = 9.4 } }]", 2),
        ("id = [{ range = { min = -5, max = 3 } }]", 1),
        ("price = [{ range = { min = 0.01, max = 9.5 } }]", 2),
        (
            "day = [{ range = { min = \"2026-01-01\", max = \"2026-12-31\" } }]",
            1,
        ),
        ("day = [{ range = { min = 2026-01-02 } }]", 1),
        ("code = [{ range = { max = \"SE\" } }]", 1),
        ("code = [{ pattern = \"^[A-Z]{2}$\" }]", 2),
        ("code = [{ pattern = '\\d' }]", 2),
        ("code = [{ pattern = \"it's\" }]", 3),
        ("id = [{ pattern = \"^[0-9]$\" }]", 0),
    ] {
        let p = built(&format!("[tests.m]\n{check}\n"));
        let (ok, text, tests) = pqflow(&p, &["test"]);
        assert_eq!(tests[0]["failing_rows"], failing, "{check}: {text}");
        assert_eq!(ok, failing == 0, "{check}: {text}");
    }
}

#[test]
fn a_failure_prints_its_query_and_a_warning_fails_nothing() {
    let p = built(
        "[tests.m]\namount = [{ check = { range = { min = 1, max = 9 } }, severity = \"warn\" }]\n",
    );
    let (ok, text, _) = pqflow(&p, &["test"]);
    assert!(ok, "{text}");
    for wants in [
        "⚠ range  m.amount  3 failing rows (warn)",
        r#"SELECT * FROM "m" WHERE "amount" < 1 OR "amount" > 9"#,
    ] {
        assert!(text.contains(wants), "{wants}: {text}");
    }
}

#[test]
fn a_range_of_numbers_on_a_column_of_words_cannot_run() {
    let p = built("[tests.m]\ncode = [{ range = { min = 1 } }]\n");
    let (ok, text, _) = pqflow(&p, &["test"]);
    assert!(!ok, "{text}");
    assert!(text.contains("range test on m.code"), "{text}");
}

#[test]
fn a_pattern_that_cannot_be_read_names_its_check() {
    let p = built("[tests.m]\ncode = [{ pattern = \"[A\" }]\n");
    let (ok, text, _) = pqflow(&p, &["test"]);
    assert!(!ok);
    assert!(text.contains("pattern test on m.code"), "{text}");
}

const RIGHT: &str = "[tests.m.columns]\nday = \"date\"\nid = \"bigint\"\namount = \"double\"\n\
     price = \"decimal(10, 2)\"\ncode = \"text\"\n";

#[test]
fn the_expected_columns_pass_in_any_order() {
    let p = built(RIGHT);
    let (ok, text, tests) = pqflow(&p, &["test"]);
    assert!(ok, "{text}");
    assert!(text.contains("✓ columns  m\n"), "{text}");
    let passed = json!([{"kind": "column", "name": "m columns", "status": "passed",
        "failing_rows": null, "error": null}]);
    assert_eq!(tests, passed);
}

#[test]
fn wrong_columns_are_named_and_hold_back_what_reads_the_model() {
    let wrong = RIGHT
        .replace("\"bigint\"", "\"text\"")
        .replace("code", "country")
        .replace("(10, 2)", "");
    let p = project(&wrong);
    let (ok, text, tests) = pqflow(&p, &["run", "--test"]);
    assert!(!ok, "{text}");
    for wants in [
        "✗ columns  m  3 wrong columns\n",
        "    country is missing, expected text\n",
        "    id is bigint, expected text\n",
        "    code is not expected, a column of type text\n",
        "not built: reads 'm', which failed its tests",
    ] {
        assert!(text.contains(wants), "{wants}: {text}");
    }
    assert_eq!(
        tests[0]["error"],
        "country is missing, expected text; id is bigint, expected text; \
         code is not expected, a column of type text"
    );
    assert!(!p.path().join("out/reader.parquet").exists());
    let (ok, after, again) = pqflow(&p, &["test"]);
    assert!(!ok, "{after}");
    assert_eq!(again, tests);
}

#[test]
fn the_columns_of_a_view_and_of_a_source_are_checked() {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("data")).unwrap();
    p.write("data/s.csv", "id,note\n1,a\n");
    let columns = "id = \"bigint\"\nnote = \"text\"\n";
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\ns = \"data/s.csv\"\n\
             [tests.s.columns]\n{columns}[tests.V.columns]\n{columns}"
        ),
    );
    p.write(
        "models/V.sql",
        "-- pqflow: materialized=view\nSELECT * FROM s",
    );
    let (ok, text, tests) = pqflow(&p, &["test"]);
    assert!(ok, "{text}");
    assert_eq!(tests.as_array().unwrap().len(), 2, "{text}");
}

#[test]
fn a_column_called_columns_still_has_a_list_of_checks() {
    let p = project("[tests.c]\ncolumns = [\"not_null\"]\n");
    p.write("models/c.sql", "SELECT 1 AS columns");
    let (ok, text, tests) = pqflow(&p, &["run", "--test"]);
    assert!(ok, "{text}");
    assert_eq!(tests[0]["name"], "c.columns not_null");
}

#[test]
fn a_mistake_in_a_check_is_found_when_the_project_is_read() {
    for (tests, wants) in [
        (
            "[tests.m]\nc = [{ range = {} }]",
            "needs `min`, `max` or both",
        ),
        (
            "[tests.m]\nc = [{ range = { min = 2, max = 1.5 } }]",
            "`min` is above `max`",
        ),
        (
            "[tests.m]\nc = [{ range = { min = 2, max = \"3\" } }]",
            "must be of one kind",
        ),
        (
            "[tests.m]\nc = [{ range = { min = true } }]",
            "not a number, a date or a text",
        ),
        (
            "[tests.m]\nc = [{ range = { max = inf } }]",
            "not a number, a date or a text",
        ),
        ("[tests.m]\nc = [{ range = { low = 1 } }]", "low"),
        ("[tests.m]\nc = [{ pattern = 1 }]", "m.c"),
        ("[tests.m]\nc = [{ columns = { a = \"text\" } }]", "columns"),
        ("[tests.m]\ncolumns = {}", "names no column"),
        (
            "[tests.m.columns]\na = \"txt\"",
            "column \"a\": \"txt\" is not a type",
        ),
        (
            "[tests.m.columns]\na = [\"not_null\"]",
            "must have a type in quotes",
        ),
    ] {
        let e = toml::from_str::<Config>(&format!("[sources]\n{tests}\n")).unwrap_err();
        let e = e.to_string();
        assert!(e.contains("m.c") && e.contains(wants), "{tests}: {e}");
    }
}

#[test]
fn the_catalog_lists_the_checks() {
    let p = built(
        "[tests.m]\namount = [{ range = { min = 0, max = 9.5 } }]\n\
         code = [{ check = { pattern = \"^S\" }, severity = \"warn\" }]\n\
         day = [{ range = { min = 2026-01-01 } }]\ncolumns = { id = \"INTEGER\" }\n",
    );
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("catalog")
        .current_dir(p.path())
        .output()
        .unwrap();
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    let models = doc["models"].as_array().unwrap();
    let m = models.iter().find(|m| m["name"] == "m").unwrap();
    assert_eq!(
        m["tests"],
        json!([
            {"column": "amount", "checks": [{"kind": "range", "min": 0, "max": 9.5}]},
            {"column": "code", "checks": [{"kind": "pattern", "severity": "warn", "pattern": "^S"}]},
            {"column": null, "checks": [{"kind": "columns", "types": {"id": "int"}}]},
            {"column": "day", "checks": [{"kind": "range", "min": "2026-01-01"}]},
        ])
    );
}

#[test]
fn a_table_whose_name_has_a_capital_is_checked() {
    let p = project(
        "[tests.Top]\nid = [{ range = { min = 2 } }, { pattern = \"^1$\" }]\n\
         [tests.Top.columns]\nid = \"bigint\"\n",
    );
    p.write("models/Top.sql", "SELECT 1 AS id");
    let (ok, text, tests) = pqflow(&p, &["run", "--test"]);
    assert!(!ok, "{text}");
    let status = |i: usize| (tests[i]["name"].clone(), tests[i]["status"].clone());
    assert_eq!(status(0), (json!("Top columns"), json!("passed")), "{text}");
    assert_eq!(
        status(1),
        (json!("Top.id range"), json!("failed")),
        "{text}"
    );
    assert_eq!(
        status(2),
        (json!("Top.id pattern"), json!("passed")),
        "{text}"
    );
}

#[test]
fn the_newest_day_needs_its_share_of_the_usual_rows() {
    // Three rows on each of three days, a day with 30, and two on the newest one.
    let sales = "WITH days(sold_on, sold) AS (VALUES ('2026-03-01', 3), ('2026-03-02', 3), \
         ('2026-03-03', 3), ('2026-03-04', 30), ('2026-03-05', 2)) \
         SELECT CAST(sold_on AS DATE) AS day, UNNEST(generate_series(1, sold)) AS id FROM days \
         UNION ALL SELECT NULL, 1";
    for (share, model, failing) in [
        ("0.5", sales.to_string(), 0),
        ("1", sales.to_string(), 1),
        ("0.9", sales.to_string(), 1),
        (
            "1",
            format!("SELECT * FROM ({sales}) WHERE day < '2026-03-05'"),
            0,
        ),
        (
            "2",
            format!("SELECT * FROM ({sales}) WHERE day = '2026-03-05'"),
            0,
        ),
        ("1", format!("SELECT * FROM ({sales}) WHERE id < 0"), 0),
    ] {
        let p = project(&format!(
            "[tests.sales]\nday = [{{ newest_rows = {{ at_least = {share} }} }}]\n"
        ));
        p.write("models/sales.sql", &model);
        let (ok, text, _) = pqflow(&p, &["run"]);
        assert!(ok, "{text}");
        let (ok, text, tests) = pqflow(&p, &["test"]);
        assert_eq!(tests[0]["failing_rows"], failing, "{share}: {text}");
        assert_eq!(ok, failing == 0, "{share}: {text}");
    }

    for (check, wants) in [
        ("{ newest_rows = { at_least = 0 } }", "a number above 0"),
        (
            "{ newest_rows = { at_least = \"half\" } }",
            "a number above 0",
        ),
        (
            "{ check = { newest_rows = { at_least = 1 } }, severity = \"quarantine\" }",
            "newest_rows",
        ),
    ] {
        let p = project(&format!("[tests.m]\nday = [{check}]\n"));
        let (ok, text, _) = pqflow(&p, &["run"]);
        assert!(!ok && text.contains(wants), "{check}: {text}");
    }
}
