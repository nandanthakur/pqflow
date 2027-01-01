//! A command opens only the sources it reads, so one that is missing stops only
//! the commands that read it.

use crate::common::{ids, write_events, TempProject};
use pqflow::internals::query::Reader;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::collections::BTreeSet;
use std::process::Command;
use std::sync::Arc;

/// A source of each kind that can't be opened, in any build, and what the error says.
const BROKEN: [(&str, &str, &str); 3] = [
    (
        "no_file",
        "\"data/gone.parquet\"",
        "source 'no_file' not found at",
    ),
    (
        "no_book",
        "\"data/gone.xlsx\"",
        "source 'no_book' not found at",
    ),
    (
        "no_db",
        "{ type = \"sqlite\", connection = \"data/gone.db\", table = \"t\" }",
        "registering source 'no_db'",
    ),
];

/// `m` and the view `v` read `events`; the view `broken` and `reads_broken`
/// (through it) read `source`. The checks, the metric `n` and the SQL test read
/// only what works.
async fn project(name: &str, source: &str) -> TempProject {
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n{name} = {source}\n\
             [tests.events]\nid = [\"not_null\"]\n[tests.v]\nid = [\"unique\"]\n\
             [metrics.n]\ntable = \"v\"\nexpression = \"COUNT(*)\"\n\
             [metrics.bad]\ntable = \"broken\"\nexpression = \"COUNT(*)\"\n"
        ),
    );
    p.write("models/m.sql", "SELECT id FROM events");
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM events",
    );
    p.write(
        "models/broken.sql",
        &format!("-- pqflow: materialized=view\nSELECT * FROM {name}"),
    );
    p.write("models/reads_broken.sql", "SELECT * FROM broken");
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    p.write("data_tests/ids.sql", "SELECT * FROM m WHERE id < 0");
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
async fn an_unread_source_that_is_missing_stops_no_command() {
    for (name, source, _) in BROKEN {
        let p = project(name, source).await;
        for args in [
            vec!["run", "--select", "m"],
            vec!["run", "--select", "v", "--explain"],
            vec!["query", "SELECT * FROM events"],
            vec!["query", "SELECT * FROM m JOIN v USING (id)"],
            vec!["query", "DESCRIBE events"],
            vec!["query", "EXPLAIN SELECT * FROM v"],
            vec!["query", "SELECT 1"],
            vec!["test"],
            vec!["metric", "n"],
        ] {
            let (ok, text) = cli(&p, &args);
            assert!(ok, "{name} {args:?}: {text}");
        }
        std::fs::remove_file(p.path().join("models/broken.sql")).unwrap();
        std::fs::remove_file(p.path().join("models/reads_broken.sql")).unwrap();
        let toml = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
        p.write("pqflow.toml", toml.split("[metrics.bad]").next().unwrap());
        for args in [["run"], ["compile"]] {
            let (ok, text) = cli(&p, &args);
            assert!(ok, "{name} {args:?}: {text}");
        }
    }
}

#[tokio::test]
async fn a_missing_source_that_is_read_stops_the_command() {
    for (name, source, message) in BROKEN {
        let p = project(name, source).await;
        assert!(cli(&p, &["run", "--select", "m"]).0);
        let select = format!("SELECT * FROM {name}");
        for args in [
            vec!["run"],
            vec!["run", "--select", "broken"],
            vec!["run", "--select", "+reads_broken"],
            vec!["query", &select],
            vec!["query", "SELECT * FROM broken"],
            vec!["metric", "bad"],
            vec!["compile"],
        ] {
            let (ok, text) = cli(&p, &args);
            assert!(!ok && text.contains(message), "{args:?}: {text}");
        }
        p.write("data_tests/bad.sql", "SELECT * FROM broken");
        let (ok, text) = cli(&p, &["test"]);
        assert!(!ok && text.contains(message), "{text}");
        // What ran before it is still reported.
        assert!(text.contains("events.id"), "{text}");
    }
}

#[tokio::test]
async fn a_query_that_lists_tables_sees_every_source() {
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "SE")]).await;
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    for sql in ["SHOW TABLES", "SHOW COLUMNS FROM events"] {
        let (ok, text) = cli(&p, &["query", sql]);
        assert!(ok && text.contains("events"), "{sql}: {text}");
    }
    let csv = p.path().join("copy.csv");
    let (ok, text) = cli(
        &p,
        &["query", &format!("COPY events TO '{}'", csv.display())],
    );
    assert!(ok && csv.exists(), "{text}");
}

#[tokio::test]
async fn a_reader_opens_each_source_once() {
    let p = project(BROKEN[0].0, BROKEN[0].1).await;
    let loaded = load_project(p.path()).unwrap();
    let work = Work::on(&loaded);
    let mut reader = Reader::new(&work);
    let mut opened = Vec::new();
    for tables in [["events"], ["v"]] {
        let tables = tables.iter().map(|t| t.to_string()).collect();
        let ctx = reader.context(&tables).await.unwrap();
        opened.push(ctx.table_provider("events").await.unwrap());
    }
    assert!(Arc::ptr_eq(&opened[0], &opened[1]));
    // Tables asked for later are added, and so are the views that read them.
    let ctx = reader.context(&BTreeSet::new()).await.unwrap();
    assert!(!ctx.table_exist("broken").unwrap());
    let rows = "COPY (SELECT 1 AS id) TO '{}' STORED AS PARQUET"
        .replace("{}", p.path().join("data/gone.parquet").to_str().unwrap());
    ctx.sql(&rows).await.unwrap().collect().await.unwrap();
    let broken = BTreeSet::from(["broken".to_string()]);
    let ctx = reader.context(&broken).await.unwrap();
    assert!(ctx.table_exist("broken").unwrap());
}

/// Makes a file unreadable without a change that a run can see, so it fails if it is opened.
fn spoil(p: &TempProject, file: &str) {
    let path = p.path().join(file);
    let old = std::fs::metadata(&path).unwrap();
    std::fs::write(&path, vec![b'x'; old.len() as usize]).unwrap();
    let written = std::fs::File::options().write(true).open(&path).unwrap();
    written.set_modified(old.modified().unwrap()).unwrap();
}

/// `m` reads `a`; `deep` reads `b` through a view, and `both` reads `m` and `c`.
async fn three_sources() -> TempProject {
    let p = TempProject::new();
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    for name in ["a", "b", "c"] {
        let copy = p.path().join(format!("data/{name}.parquet"));
        std::fs::copy(p.path().join("data/events.parquet"), copy).unwrap();
    }
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\na = \"data/a.parquet\"\nb = \"data/b.parquet\"\n\
         c = \"data/c.parquet\"\n[tests.v]\nid = [\"not_null\"]\n\
         [models.m]\ntags = [\"table\"]\n[models.deep]\ntags = [\"table\"]\n\
         [models.both]\ntags = [\"table\"]\n",
    );
    p.write("models/m.sql", "SELECT id FROM a");
    p.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT id FROM b",
    );
    p.write("models/deep.sql", "SELECT id FROM v");
    p.write("models/both.sql", "SELECT m.id FROM m JOIN c USING (id)");
    p
}

const TABLES: [&str; 3] = ["run", "--select", "tag:table"];

#[tokio::test]
async fn a_source_that_only_up_to_date_models_read_is_not_opened() {
    let p = three_sources().await;
    let (ok, text) = cli(&p, &TABLES);
    assert!(ok, "{text}");
    for file in ["data/a.parquet", "data/b.parquet", "data/c.parquet"] {
        spoil(&p, file);
    }
    for more in [&[][..], &["--keep-going"]] {
        let (ok, text) = cli(&p, &[&TABLES[..], more].concat());
        assert!(ok, "{text}");
        assert_eq!(text.matches("up to date").count(), 3, "{text}");
    }
    // One that is built again opens its own, and not those of the model it reads.
    write_events(&p, &[(1, 1, "SE")]).await;
    std::fs::copy(
        p.path().join("data/events.parquet"),
        p.path().join("data/c.parquet"),
    )
    .unwrap();
    let (ok, text) = cli(&p, &TABLES);
    assert!(ok, "{text}");
    assert_eq!(text.matches("up to date").count(), 2, "{text}");
    assert_eq!(ids(&p.path().join("out/both.parquet")).await, [1]);
    let (ok, text) = cli(&p, &["run", "--full"]);
    assert!(!ok && text.contains("registering source 'a'"), "{text}");
}

/// The view isn't registered by a run that builds nothing from it.
#[tokio::test]
async fn a_test_opens_the_source_of_an_up_to_date_model() {
    let p = three_sources().await;
    std::fs::create_dir(p.path().join("data_tests")).unwrap();
    p.write(
        "data_tests/ids.sql",
        "SELECT d.id FROM deep d JOIN v ON d.id = v.id + 9",
    );
    let run = [&TABLES[..], &["--test"]].concat();
    for _ in 0..2 {
        let (ok, text) = cli(&p, &run);
        assert!(ok && text.contains("tests: 1 passed"), "{text}");
    }
}

#[tokio::test]
async fn a_source_that_went_missing_stops_the_run_before_anything_is_built() {
    let p = three_sources().await;
    let (ok, text) = cli(&p, &["run"]);
    assert!(ok, "{text}");
    write_events(&p, &[(1, 1, "SE")]).await;
    std::fs::copy(
        p.path().join("data/events.parquet"),
        p.path().join("data/a.parquet"),
    )
    .unwrap();
    std::fs::remove_file(p.path().join("data/c.parquet")).unwrap();
    let (ok, text) = cli(&p, &["run"]);
    assert!(!ok && text.contains("source 'c' not found"), "{text}");
    assert_eq!(ids(&p.path().join("out/m.parquet")).await, [1, 2]);
}

/// `WITH events AS (SELECT … FROM events)` reads the source inside its own CTE.
#[tokio::test]
async fn a_cte_named_like_the_source_it_reads_still_reads_it() {
    let p = TempProject::new();
    let sql = "WITH events AS (SELECT * FROM events WHERE id > 1) SELECT id FROM events";
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    p.write("models/m.sql", sql);
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let loaded = load_project(p.path()).unwrap();
    let work = Work::on(&loaded);
    for rows in [Some(1), None] {
        let stats = runner::run_with(&work, &options).await.unwrap();
        assert_eq!(stats.first().map(|s| s.rows_written), rows);
    }
    // The model sees that its source changed.
    write_events(&p, &[(1, 1, "SE"), (2, 2, "DK"), (3, 3, "SE")]).await;
    let stats = runner::run_with(&work, &options).await.unwrap();
    assert_eq!(stats.first().map(|s| s.rows_written), Some(2));
    let (ok, text) = cli(&p, &["query", sql]);
    assert!(ok, "{text}");
}
