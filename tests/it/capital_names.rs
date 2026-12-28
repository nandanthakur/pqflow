//! Models and sources whose names have capital letters. DataFusion registers `Top` as `top`,
//! and reads that for `FROM Top`, so what is read has to be found by that name.

use crate::common::TempProject;
use pqflow::internals::dag::Dag;
use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

const VIEW: &str = "-- pqflow: materialized=view\n";

/// `Reader` comes before `Top` by name, so it is only built after it when it is known to read it.
fn project(header: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    std::fs::create_dir_all(p.path().join("data_tests")).unwrap();
    p.write("data/orders.csv", "id\n1\n2\n");
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nOrders = \"data/orders.csv\"\n",
    );
    p.write("models/Top.sql", &format!("{header}SELECT id FROM Orders"));
    p.write("models/Reader.sql", "SELECT COUNT(*) AS n FROM Top");
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let (stdout, stderr) = (&out.stdout, &out.stderr);
    let text = [stdout, stderr].map(|t| String::from_utf8_lossy(t).into_owned());
    (out.status.success(), text.concat())
}

fn dag(models: &[(&str, &str)], sources: &[&str]) -> anyhow::Result<Dag> {
    let models: BTreeMap<_, _> = models
        .iter()
        .map(|(name, sql)| (name.to_string(), sql.to_string()))
        .collect();
    let sources: BTreeSet<_> = sources.iter().map(|s| s.to_string()).collect();
    Dag::from_sql(models, &sources)
}

#[test]
fn a_model_is_built_after_the_ones_it_reads_and_again_when_they_change() {
    for header in ["", VIEW] {
        let p = project(header);
        for command in ["compile", "run"] {
            let (ok, text) = cli(&p, &[command]);
            assert!(ok, "{command}: {text}");
        }
        let (ok, text) = cli(&p, &["run"]);
        assert!(ok && text.contains("- Reader  up to date"), "{text}");

        p.write("data/orders.csv", "id\n1\n2\n3\n");
        let (ok, text) = cli(&p, &["run"]);
        assert!(ok && text.contains("✓ Reader"), "{text}");
        let (ok, text) = cli(&p, &["query", "SELECT n AS rows_read FROM Reader"]);
        assert!(ok && text.contains("| 3 "), "{text}");
    }
}

#[test]
fn a_query_reads_a_source() {
    let p = project("");
    let (ok, text) = cli(&p, &["query", "SELECT COUNT(*) AS n FROM Orders"]);
    assert!(ok && text.contains("| 2 "), "{text}");
}

#[test]
fn a_sql_test_belongs_to_the_model_it_reads() {
    let p = project("");
    // Models that are built whether or not anything is known to read them.
    p.write("models/Top.sql", "SELECT 1 AS id UNION ALL SELECT 2");
    p.write("models/Reader.sql", "SELECT 1 AS n");
    p.write("data_tests/no_rows.sql", "SELECT * FROM Top WHERE id > 1");
    let (ok, text) = cli(&p, &["run", "--test"]);
    assert!(!ok && text.contains("no_rows  1 failing row"), "{text}");
    let (ok, text) = cli(&p, &["test", "--select", "Top"]);
    assert!(!ok && text.contains("no_rows  1 failing row"), "{text}");
}

#[test]
fn a_unit_test_gives_rows_by_the_name_of_the_model() {
    let p = project("");
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nOrders = \"data/orders.csv\"\n\
         [unit_tests.counts]\nmodel = \"Reader\"\ngiven.Top = [{ id = 1 }]\nexpect = [{ n = 1 }]\n",
    );
    let (ok, text) = cli(&p, &["test", "--unit"]);
    assert!(ok, "{text}");
}

#[test]
fn the_name_as_it_is_written_comes_first() {
    let dag = dag(
        &[
            ("Top", "SELECT * FROM top"),
            ("a", "SELECT * FROM \"My-Top\""),
        ],
        &["top", "My-Top"],
    )
    .unwrap();
    assert_eq!(dag.get("Top").unwrap().sources, ["top"]);
    assert!(dag.get("Top").unwrap().deps.is_empty());
    assert_eq!(dag.get("a").unwrap().sources, ["My-Top"]);
}

#[test]
fn a_name_that_could_be_either_of_two_is_an_error() {
    let err = dag(&[("a", "SELECT * FROM top")], &["Top", "TOP"]).unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "model 'a': 'TOP' and 'Top' are the same table name in SQL; rename one"
    );
    // Nothing reads them, so nothing is wrong yet.
    dag(&[("a", "SELECT 1")], &["Top", "TOP"]).unwrap();
}
