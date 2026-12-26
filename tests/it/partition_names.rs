//! A partition's column and value are a directory name, where some characters are
//! escaped. Whatever they are, a model that loads reads back every row it wrote.

use crate::common::{self, TempProject};
use datafusion::arrow::util::display::array_value_to_string;
use object_store::memory::InMemory;
use pqflow::internals::event::Events;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{compact, load_project};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

const PUNCTUATION: &str = " !\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~";

/// A local `output_dir` and one in a store of its own.
fn output_dirs() -> [String; 2] {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let bucket = format!("names-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
    use_store(Scheme::S3, &bucket, Arc::new(InMemory::new()));
    ["out".to_string(), format!("s3://{bucket}/out")]
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A project of `m`, partitioned by the date `column`, and `down`, which reads it.
async fn project(output_dir: &str, column: &str, settings: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{output_dir}\"\n[sources]\nevents = \"data/events.parquet\"\n\
             [models.m]\npartition_by = [{}]\n{settings}",
            toml::Value::from(column)
        ),
    );
    let day = quoted(column);
    p.write(
        "models/m.sql",
        &format!("SELECT id, CAST(ts AS DATE) AS {day} FROM events"),
    );
    p.write("models/down.sql", &format!("SELECT id, {day} AS d FROM m"));
    common::write_events(&p, &[(1, 1, "SE"), (2, 1, "NO"), (3, 2, "SE")]).await;
    p
}

async fn run(p: &TempProject) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(p.path())?;
    runner::run_with(p.path(), &cfg, &dag, &RunOptions::default()).await?;
    Ok(())
}

/// Each row as its values joined by `|`.
async fn rows(p: &TempProject, sql: &str) -> Vec<String> {
    let (cfg, dag) = load_project(p.path()).unwrap();
    let ctx = runner::context_with_models(p.path(), &cfg, &dag)
        .await
        .unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        for row in 0..b.num_rows() {
            let values: Vec<String> = b
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, row).unwrap())
                .collect();
            rows.push(values.join("|"));
        }
    }
    rows
}

fn names() -> Vec<String> {
    PUNCTUATION
        .chars()
        .chain("éÅ日\u{1}\u{7f}".chars())
        .map(|c| format!("a{c}b"))
        .chain(["day", "Day 1", ".", "=", "%", "día"].map(String::from))
        .collect()
}

#[tokio::test]
async fn a_partition_column_reads_back_or_is_refused() {
    let (mut refused, mut wrong) = (Vec::new(), Vec::new());
    for output_dir in output_dirs() {
        for column in names() {
            let p = project(&output_dir, &column, "").await;
            if let Err(e) = load_project(p.path()) {
                let e = format!("{e:#}");
                assert!(e.contains("model 'm'") && e.contains(&column), "{e}");
                refused.push(column);
                continue;
            }
            run(&p).await.unwrap();
            let day = quoted(&column);
            let all = format!("SELECT id, {day} FROM m ORDER BY id");
            let one = format!("SELECT id FROM m WHERE {day} = DATE '2026-01-02'");
            let three = ["1|2026-01-01", "2|2026-01-01", "3|2026-01-02"];
            let same = rows(&p, &all).await == three
                && rows(&p, &one).await == ["3"]
                && rows(&p, "SELECT id, d FROM down ORDER BY id").await == three;
            if !same {
                wrong.push(format!("{column:?} in {output_dir}"));
            }
        }
    }
    assert!(wrong.is_empty(), "rows lost for {}", wrong.join(", "));
    // Not more than has to be: these are what the paths can't hold.
    let expected: Vec<String> = names()
        .into_iter()
        .filter(|n| {
            n.chars()
                .any(|c| "\"#%*/<=>?[\\]^`{|}~".contains(c) || c.is_control() || !c.is_ascii())
        })
        .collect();
    assert_eq!(refused, [expected.clone(), expected].concat());
}

const LOOKBACK: &str =
    "materialized = \"incremental\"\nupdated_at = \"id\"\nlookback = \"5 days\"\n";
const REFRESH: &str = "materialized = \"incremental\"\nupdated_at = \"id\"\n\
                       refresh = [{ within = \"5 days\", every = \"run\" }]\n";

#[tokio::test]
async fn lookback_and_refresh_replace_partitions_of_an_unusual_column() {
    let column = "my day's $(1), a+b@c:d;e&f!";
    for settings in [LOOKBACK, REFRESH] {
        for output_dir in output_dirs() {
            let p = project(&output_dir, column, settings).await;
            run(&p).await.unwrap();
            // One day changes, one stays, one goes and one is new.
            common::write_events(&p, &[(1, 1, "SE"), (20, 1, "NO"), (4, 3, "SE")]).await;
            run(&p).await.unwrap();
            let sql = format!("SELECT id, {} FROM m ORDER BY id", quoted(column));
            let expected = ["1|2026-01-01", "4|2026-01-03", "20|2026-01-01"];
            assert_eq!(rows(&p, &sql).await, expected, "{settings} {output_dir}");
        }
    }
}

#[tokio::test]
async fn lookback_and_refresh_refuse_a_column_that_would_not_read_back() {
    for settings in [LOOKBACK, REFRESH] {
        let p = project("out", "day#1", settings).await;
        let e = load_project(p.path()).unwrap_err().to_string();
        assert!(e.contains("model 'm'") && e.contains("'day#1'"), "{e}");
    }
}

#[tokio::test]
async fn an_empty_output_of_an_unusual_column_keeps_its_columns() {
    for output_dir in output_dirs() {
        let p = project(&output_dir, "my day's $(1)&", "").await;
        p.write(
            "models/m.sql",
            "SELECT id, ts AS \"my day's $(1)&\" FROM events WHERE id > 9",
        );
        run(&p).await.unwrap();
        let sql = "SELECT COUNT(*), COUNT(\"my day's $(1)&\") FROM m";
        assert_eq!(rows(&p, sql).await, ["0|0"], "{output_dir}");
    }
}

#[tokio::test]
async fn every_partition_value_reads_back() {
    let mut values: Vec<String> = PUNCTUATION.chars().map(|c| format!("a{c}b")).collect();
    values.extend(
        [
            "", ".", "..", "/", "%2F", "a%20b", "é", "日本", "a=b/c=d", " x ",
        ]
        .map(String::from),
    );
    let selects: Vec<String> = values
        .iter()
        .enumerate()
        .map(|(i, v)| format!("SELECT {i} AS id, '{}' AS v", v.replace('\'', "''")))
        .collect();
    let expected: Vec<String> = values
        .iter()
        .enumerate()
        .map(|(i, v)| format!("{i}|{v}"))
        .collect();
    for output_dir in output_dirs() {
        let p = project(&output_dir, "v", "").await;
        p.write("models/m.sql", &selects.join("\nUNION ALL "));
        p.write("models/down.sql", "SELECT id, v AS d FROM m");
        run(&p).await.unwrap();
        for step in ["run", "compact"] {
            if step == "compact" {
                let (cfg, dag) = load_project(p.path()).unwrap();
                compact::compact(p.path(), &cfg, &dag, Some("m"), &Events::default())
                    .await
                    .unwrap();
            }
            let all = rows(&p, "SELECT id, v FROM m ORDER BY id").await;
            assert_eq!(all, expected, "{step} {output_dir}");
            for (i, v) in values.iter().enumerate() {
                let one = format!("SELECT id FROM m WHERE v = '{}'", v.replace('\'', "''"));
                assert_eq!(
                    rows(&p, &one).await,
                    [i.to_string()],
                    "{v:?} {step} {output_dir}"
                );
            }
        }
        let down = rows(&p, "SELECT id, d FROM down ORDER BY id").await;
        assert_eq!(down, expected, "{output_dir}");
    }
}
