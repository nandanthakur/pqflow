//! A time in the SQL that is too late for nanoseconds, such as `TIMESTAMP '9999-12-31'`.

use crate::common::TempProject;
use std::process::Command;

/// Whether it exits 0, and what it prints.
fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [o.stdout, o.stderr].concat();
    (o.status.success(), String::from_utf8(text).unwrap())
}

fn project(model: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write(
        "data/prices.csv",
        "id,valid_to\n1,2026-03-01T00:00:00\n2,\n",
    );
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nprices = \"data/prices.csv\"\n",
    );
    p.write("models/m.sql", model);
    p
}

/// Case D18 of pqflow-testbed, and the other ways to write such a time.
#[test]
fn the_end_of_a_row_that_is_still_valid_can_be_written() {
    for end in [
        "TIMESTAMP '9999-12-31'",
        "CAST('9999-12-31' AS TIMESTAMP)",
        "'9999-12-31 00:00:00'::timestamp",
    ] {
        let p = project(&format!(
            "SELECT id, coalesce(valid_to, {end}) AS valid_to FROM prices"
        ));
        let (ok, text) = cli(&p, &["run"]);
        assert!(ok, "{end}: {text}");
        for sql in [
            "SELECT id FROM m WHERE valid_to = TIMESTAMP '9999-12-31'",
            "SELECT id FROM m WHERE valid_to > TIMESTAMP '2026-03-02'",
        ] {
            let (ok, text) = cli(&p, &["query", sql]);
            assert!(ok && text.contains("| 2 "), "{sql}: {text}");
            assert!(!text.contains("| 1 "), "{sql}: {text}");
        }
    }
}

/// Also in a view, in a test and below `EXPLAIN`.
#[test]
fn such_a_time_is_read_wherever_the_project_has_sql() {
    let p = project(
        "-- pqflow: materialized=view\n\
         SELECT id, coalesce(valid_to, TIMESTAMP '9999-12-31') AS valid_to FROM prices",
    );
    p.write("models/n.sql", "SELECT id, valid_to FROM m");
    std::fs::create_dir_all(p.path().join("data_tests")).unwrap();
    p.write(
        "data_tests/ends.sql",
        "SELECT id FROM m WHERE valid_to > TIMESTAMP '9999-12-31'",
    );
    for args in [
        &["run"][..],
        &["test"],
        &["compile"],
        &["catalog"],
        &["query", "EXPLAIN SELECT TIMESTAMP '9999-12-31'"],
    ] {
        let (ok, text) = cli(&p, args);
        assert!(ok, "{args:?}: {text}");
        assert!(!text.contains("rror: "), "{args:?}: {text}");
    }
}

/// What works today gives the same, and what is no time stays an error.
#[test]
fn other_times_keep_their_type() {
    let p = project("SELECT id FROM prices");
    let kind = |sql: &str| cli(&p, &["query", &format!("SELECT arrow_typeof({sql}) AS t")]);
    let (_, text) = kind("TIMESTAMP '2026-03-01'");
    assert!(text.contains("Timestamp(ns)"), "{text}");
    let (_, text) = kind("TIMESTAMP '9999-12-31'");
    assert!(text.contains("Timestamp(µs)"), "{text}");
    let (ok, text) = cli(
        &p,
        &[
            "query",
            "SELECT TRY_CAST('9999-12-31' AS TIMESTAMP) IS NULL AS t",
        ],
    );
    assert!(ok && text.contains("true"), "{text}");
    let (ok, text) = cli(&p, &["query", "SELECT TIMESTAMP 'never'"]);
    assert!(!ok && text.contains("never"), "{text}");
}

/// A column with nanoseconds can't hold it, so the error says what to do.
#[test]
fn beside_nanoseconds_the_error_says_what_to_do() {
    let p = project(
        "SELECT id, coalesce(CAST(valid_to AS TIMESTAMP), TIMESTAMP '9999-12-31') AS valid_to \
         FROM prices",
    );
    let (ok, text) = cli(&p, &["run"]);
    assert!(!ok && text.contains("TIMESTAMP(6)"), "{text}");
}
