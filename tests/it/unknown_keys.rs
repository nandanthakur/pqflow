//! A key at the top level of `pqflow.toml` that pqflow doesn't know: a warning names it, and
//! the command goes on. Its value is never shown, as it may be a password.

use crate::common::TempProject;
use std::process::Command;

const TWICE: &str = "SELECT 1 AS id UNION ALL SELECT 1";

fn project(config: &str) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", config);
    project.write("models/report.sql", TWICE);
    project
}

/// Whether the command succeeded, what it printed, and its warnings.
fn pqflow(config: &str, command: &str) -> (bool, String, Vec<String>) {
    let project = project(config);
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .arg(command)
        .output()
        .unwrap();
    let text = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    let warnings = text.lines().filter_map(|l| l.strip_prefix("warning: "));
    let warnings = warnings.map(String::from).collect();
    (out.status.success(), text, warnings)
}

fn did_you_mean(key: &str, known: &str) -> String {
    format!(
        "pqflow.toml: the unknown key '{key}' is ignored; did you mean '{known}'? A later \
         version will refuse it"
    )
}

#[test]
fn a_misspelled_table_gives_a_warning_and_the_command_goes_on() {
    let config = "[sources]\n[test.report]\nid = [\"unique\"]\n";
    for command in ["run", "test", "dag"] {
        let (ok, text, warnings) = pqflow(config, command);
        assert!(ok, "{command}: {text}");
        assert_eq!(warnings, [did_you_mean("test", "tests")], "{command}");
    }
}

#[test]
fn every_unknown_key_has_a_warning_with_the_nearest_known_one() {
    for (key, known) in [
        ("memory_limt", "memory_limit"),
        ("remote_locks", "remote_lock"),
        ("outputdir", "output_dir"),
        ("Vars", "vars"),
    ] {
        let config = format!("{key} = 1\nmetric = 1\n[sources]\n");
        let (ok, text, mut warnings) = pqflow(&config, "dag");
        assert!(ok, "{text}");
        warnings.sort();
        let mut expected = [did_you_mean(key, known), did_you_mean("metric", "metrics")];
        expected.sort();
        assert_eq!(warnings, expected);
    }
}

#[test]
fn a_key_like_no_other_gets_the_list_and_its_value_is_not_shown() {
    let (ok, text, warnings) = pqflow("password = \"hunter2\"\n[sources]\n", "dag");
    assert!(ok, "{text}");
    assert_eq!(
        warnings,
        [
            "pqflow.toml: the unknown key 'password' is ignored; the known ones are output_dir, \
             models, tests, metrics, unit_tests, memory_limit, cluster, keep_snapshots, \
             remote_lock, exact_decimals, compression, max_row_group_size, \
             bloom_filter_columns, statistics, max_page_rows, writer_version, vars, sources or \
             connections. A later version will refuse it"
        ]
    );
    assert!(!text.contains("hunter2"), "{text}");
}

#[test]
fn the_warning_comes_before_an_error_that_the_typo_causes() {
    let (ok, text, warnings) = pqflow("[source]\n", "run");
    assert!(!ok && text.contains("missing field `sources`"), "{text}");
    assert_eq!(warnings, [did_you_mean("source", "sources")]);
}

#[test]
fn no_known_key_gives_a_warning() {
    let config = r#"
output_dir = "out"
memory_limit = "1GB"
keep_snapshots = 1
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
"#;
    let (ok, text, warnings) = pqflow(config, "dag");
    assert!(ok, "{text}");
    assert!(warnings.is_empty(), "{warnings:?}");
}

#[test]
fn test_says_when_a_project_has_no_tests() {
    let (ok, text, _) = pqflow("[sources]\n", "test");
    assert!(ok, "{text}");
    assert_eq!(text, "no tests defined\n");
    // A table without a check counts as none.
    let (ok, text, _) = pqflow("[sources]\n[tests.report]\n", "test");
    assert!(ok, "{text}");
    assert_eq!(text, "no tests defined\n");
}
