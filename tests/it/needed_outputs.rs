//! A command that reads outputs registers only the ones it needs: those it names, those
//! behind the views it names, and all of them when it lists tables.

use crate::common::TempProject;
use pqflow::internals::query::Reader;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeSet;
use std::process::Command;

const VIEW: &str = "-- pqflow: materialized=view\n";

/// The tables `a` and `b`; the view `w` reads the view `v`, which reads `a`.
async fn project() -> TempProject {
    let p = TempProject::new();
    p.write("pqflow.toml", "output_dir = \"out\"\n[sources]\n");
    p.write("models/a.sql", "SELECT 1 AS id_of_a");
    p.write("models/b.sql", "SELECT 2 AS id_of_b");
    p.write("models/v.sql", &format!("{VIEW}SELECT id_of_a FROM a"));
    p.write("models/w.sql", &format!("{VIEW}SELECT id_of_a FROM v"));
    let loaded = load_project(p.path()).unwrap();
    runner::run_with(&Work::on(&loaded), &RunOptions::default())
        .await
        .unwrap();
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (
        out.status.success(),
        String::from_utf8_lossy(&text).into_owned(),
    )
}

#[tokio::test]
async fn a_reader_adds_the_outputs_that_a_later_call_needs() {
    let p = project().await;
    let loaded = load_project(p.path()).unwrap();
    let work = Work::on(&loaded);
    let mut reader = Reader::new(&work);
    for (asked, registered) in [
        (vec![], vec![]),
        (vec!["b"], vec!["b"]),
        (vec!["w"], vec!["a", "b", "v", "w"]),
        (vec!["a", "b"], vec!["a", "b", "v", "w"]),
    ] {
        let tables: BTreeSet<String> = asked.iter().map(|t| t.to_string()).collect();
        let ctx = reader.context(&tables).await.unwrap();
        let found: Vec<&str> = ["a", "b", "v", "w"]
            .into_iter()
            .filter(|t| ctx.table_exist(*t).unwrap())
            .collect();
        assert_eq!(found, registered, "{asked:?}");
    }
}

#[tokio::test]
async fn an_output_that_cannot_be_read_stops_only_what_reads_it() {
    let p = project().await;
    p.write("out/b.parquet", "not Parquet");
    for sql in ["SELECT * FROM a", "SELECT * FROM w", "SELECT 1"] {
        let (ok, text) = cli(&p, &["query", sql]);
        assert!(ok, "{sql}: {text}");
    }
    let (ok, text) = cli(&p, &["query", "SELECT * FROM b"]);
    assert!(!ok && text.contains("registering model 'b'"), "{text}");
}

#[tokio::test]
async fn every_statement_that_names_a_model_finds_it() {
    let p = project().await;
    for table in ["a", "w"] {
        for sql in [
            format!("SELECT * FROM {table}"),
            format!("SELECT * FROM datafusion.public.{table}"),
            format!("SELECT (SELECT MAX(id_of_a) FROM {table}) AS id_of_a"),
            format!("EXPLAIN SELECT id_of_a FROM {table}"),
            format!("DESCRIBE {table}"),
            format!("SHOW COLUMNS FROM {table}"),
        ] {
            let (ok, text) = cli(&p, &["query", &sql]);
            assert!(ok && text.contains("id_of_a"), "{sql}: {text}");
        }
        let (ok, text) = cli(&p, &["query", &format!("SHOW CREATE TABLE {table}")]);
        assert!(ok && text.contains(&format!("| {table} ")), "{text}");
    }
}

/// DataFusion registers `Top` as `top`, and reads that for an unquoted `Top`.
#[tokio::test]
async fn a_model_whose_name_has_capitals_is_read_without_quotes() {
    let p = TempProject::new();
    p.write("pqflow.toml", "output_dir = \"out\"\n[sources]\n");
    p.write("models/Top.sql", "SELECT 1 AS id_of_top");
    assert!(cli(&p, &["run"]).0);
    for sql in ["SELECT * FROM Top", "SELECT * FROM top"] {
        let (ok, text) = cli(&p, &["query", sql]);
        assert!(ok && text.contains("id_of_top"), "{sql}: {text}");
    }
}

#[tokio::test]
async fn listing_tables_lists_every_built_model() {
    let p = project().await;
    p.write("models/unbuilt.sql", "SELECT 3 AS id");
    // Listing a view must not fetch the sheet it reads.
    let sheet = "{ type = \"google_sheet\", url = \"https://docs.google.com/spreadsheets/d/abc\" }";
    let toml = format!("output_dir = \"out\"\n[sources]\nsheet = {sheet}\n");
    p.write("pqflow.toml", &toml);
    p.write("models/of_sheet.sql", &format!("{VIEW}SELECT * FROM sheet"));
    let (ok, text) = cli(&p, &["query", "SHOW TABLES"]);
    for table in ["a", "b", "v", "w"] {
        assert!(ok && text.contains(&format!(" {table} ")), "{text}");
    }
    assert!(!text.contains("unbuilt"), "{text}");
}

#[tokio::test]
async fn a_test_of_a_model_that_is_not_built_says_so() {
    let p = project().await;
    std::fs::remove_file(p.path().join("out/a.parquet")).unwrap();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\n[tests.a]\nid_of_a = [\"unique\"]\n",
    );
    let (ok, text) = cli(&p, &["test"]);
    let expected = "model 'a' has not been built; run `pqflow run` first";
    assert!(!ok && text.contains(expected), "{text}");
}
