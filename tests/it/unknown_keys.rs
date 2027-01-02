//! A key at the top level of `pqflow.toml` that pqflow doesn't know is an error that names it.
//! Its value is never shown, as it may be a password.

use crate::common::TempProject;
use std::process::Command;

const TWICE: &str = "SELECT 1 AS id UNION ALL SELECT 1";

fn project(config: &str) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", config);
    project.write("models/report.sql", TWICE);
    project
}

/// Whether the command succeeded, and what it printed.
fn pqflow(config: &str, command: &str) -> (bool, String) {
    let project = project(config);
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .arg(command)
        .output()
        .unwrap();
    let text = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    (out.status.success(), text)
}

fn refused(config: &str, command: &str) -> String {
    let (ok, text) = pqflow(config, command);
    assert!(!ok, "{command}: {text}");
    text
}

#[test]
fn a_misspelled_table_fails_every_command() {
    let config = "[sources]\n[test.report]\nid = [\"unique\"]\n";
    for command in ["run", "test", "dag"] {
        let text = refused(config, command);
        let expected = "    unknown key 'test' (did you mean 'tests'?)\n";
        assert!(text.ends_with(expected), "{command}: {text}");
    }
}

#[test]
fn every_unknown_key_is_named_at_once_with_the_nearest_known_one() {
    for (key, known) in [
        ("memory_limt", "memory_limit"),
        ("remote_locks", "remote_lock"),
        ("outputdir", "output_dir"),
        ("Vars", "vars"),
    ] {
        let text = refused(&format!("{key} = 1\nmetric = 1\n[sources]\n"), "dag");
        for (key, known) in [(key, known), ("metric", "metrics")] {
            let expected = format!("'{key}' (did you mean '{known}'?)");
            assert!(text.contains(&expected), "{text}");
        }
    }
}

#[test]
fn a_key_like_no_other_gets_the_list_and_its_value_is_not_shown() {
    let text = refused("password = \"hunter2\"\n[sources]\n", "dag");
    let expected = "    unknown key 'password'; the known ones are output_dir, models, \
                    tests, columns, metrics, unit_tests, memory_limit, cluster, \
                    keep_snapshots, keep_runs, remote_lock, exact_decimals, test_sources, compression, \
                    max_row_group_size, bloom_filter_columns, statistics, max_page_rows, writer_version, vars, \
                    functions, sources, connections or keys\n";
    assert!(text.ends_with(expected), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
}

#[test]
fn the_typo_is_named_and_not_the_error_that_it_causes() {
    let text = refused("[source]\n", "run");
    assert!(text.contains("did you mean 'sources'?"), "{text}");
    assert!(!text.contains("missing field"), "{text}");
}

#[test]
fn every_known_key_is_taken() {
    let config = r#"
output_dir = "out"
memory_limit = "1GB"
keep_snapshots = 1
keep_runs = 1
remote_lock = false
exact_decimals = false
compression = "zstd(3)"
max_row_group_size = 1000
bloom_filter_columns = ["id"]
statistics = "page"
max_page_rows = 1000
writer_version = "1.0"
[sources]
[connections]
[models.report]
tags = ["a"]
[tests.report]
id = ["not_null"]
[metrics.n]
table = "report"
expression = "count(*)"
[unit_tests.one]
model = "report"
expect = [{ id = 1 }, { id = 1 }]
[cluster]
scheduler = "df://localhost:50050"
[vars]
test = "anything"
[functions]
twice = { args = ["x"], sql = "x * 2" }
[columns.report]
id = { tags = ["key"] }
"#;
    let (ok, text) = pqflow(config, "dag");
    assert!(ok, "{text}");
    assert!(!text.contains("warning"), "{text}");
}

#[test]
fn test_says_when_a_project_has_no_tests() {
    let (ok, text) = pqflow("[sources]\n", "test");
    assert!(ok, "{text}");
    assert_eq!(text, "no tests defined\n");
    // A table without a check counts as none.
    let (ok, text) = pqflow("[sources]\n[tests.report]\n", "test");
    assert!(ok, "{text}");
    assert_eq!(text, "no tests defined\n");
}
