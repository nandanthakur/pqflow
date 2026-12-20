mod common;

use common::TempProject;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::*;
use std::path::Path;
use std::process::{Command, Output};

const TOML: &str = "output_dir = \"out\"\n[sources]\nnums = \"data/nums.parquet\"\n";

/// `data/<name>.parquet` from a SELECT, with Parquet row groups of `group` rows.
async fn source(project: &TempProject, name: &str, select: &str, group: usize) {
    let path = project.path().join(format!("data/{name}.parquet"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let sql = format!(
        "COPY ({select}) TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '{group}')",
        path.display()
    );
    SessionContext::new()
        .sql(&sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

/// 100 rows: id 0..99 and a grp of 0..3.
async fn nums(project: &TempProject) {
    let select = "SELECT CAST(value AS BIGINT) AS id, CAST(value % 4 AS BIGINT) AS grp \
                  FROM generate_series(0, 99) AS t(value)";
    source(project, "nums", select, 10).await;
}

async fn project_with(models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", TOML);
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    nums(&project).await;
    project
}

fn pqflow(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .current_dir(project.path())
        .args(args)
        .output()
        .unwrap()
}

fn stdout_of(project: &TempProject, args: &[&str]) -> String {
    let out = pqflow(project, args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// The analyze headers of `text`, in order.
fn headers(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|l| l.starts_with("── analyze:"))
        .collect()
}

/// The text of the block under `header`, up to the next heading or run line.
fn block<'a>(text: &'a str, header: &str) -> &'a str {
    let start = text
        .find(header)
        .unwrap_or_else(|| panic!("no {header}\n{text}"));
    let rest = &text[start + header.len()..];
    let end = rest.find("\n── ").unwrap_or(rest.len());
    &rest[..end]
}

#[tokio::test]
async fn a_write_block_shows_operator_metrics() {
    let project = project_with(&[("big", "SELECT * FROM nums WHERE id >= 50")]).await;
    let text = stdout_of(&project, &["run", "--analyze"]);
    let body = block(&text, "── analyze: big · write ──");
    let rows: Vec<u64> = body
        .split("output_rows=")
        .skip(1)
        .map(|s| {
            s.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
        })
        .map(|n| n.parse().unwrap())
        .collect();
    assert!(!rows.is_empty() && rows.iter().all(|r| *r > 0), "{body}");
}

#[tokio::test]
async fn a_scan_shows_pruned_row_groups_and_partitions() {
    let project = project_with(&[
        ("tail", "SELECT * FROM nums WHERE id >= 90"),
        (
            "by_grp",
            "-- pqflow: partition_by=grp\nSELECT id, grp FROM nums",
        ),
        ("one_grp", "SELECT id FROM by_grp WHERE grp = 2"),
    ])
    .await;
    let text = stdout_of(&project, &["run", "--analyze"]);

    let tail = block(&text, "── analyze: tail · write ──");
    assert!(
        tail.contains("row_groups_pruned_statistics=10 total → 1 matched"),
        "{tail}"
    );

    let one = block(&text, "── analyze: one_grp · write ──");
    assert!(one.contains("grp=2"), "{one}");
    for other in ["grp=0", "grp=1", "grp=3"] {
        assert!(!one.contains(other), "{other} in {one}");
    }
}

/// The directory of every file under `dir`, sorted; names carry random ids.
fn file_dirs(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "parquet") {
                found.push(d.strip_prefix(dir).unwrap().display().to_string());
            }
        }
    }
    found.sort();
    found
}

async fn rows_of(path: &Path) -> String {
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    ctx.register_table("t", df.into_view()).unwrap();
    let batches = ctx
        .sql("SELECT * FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

#[tokio::test]
async fn analyze_writes_the_same_output() {
    let models = [
        ("plain", "SELECT * FROM nums WHERE id < 70"),
        (
            "inc",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
             -- pqflow: partition_by=grp\nSELECT * FROM nums",
        ),
    ];
    let (a, b) = (project_with(&models).await, project_with(&models).await);
    stdout_of(&a, &["run"]);
    stdout_of(&b, &["run", "--analyze"]);
    for (out, directory) in [("plain.parquet", false), ("inc", true)] {
        let (pa, pb) = (
            a.path().join("out").join(out),
            b.path().join("out").join(out),
        );
        if directory {
            assert_eq!(file_dirs(&pa), file_dirs(&pb));
        }
        assert_eq!(rows_of(&pa).await, rows_of(&pb).await, "{out}");
    }
}

#[tokio::test]
async fn parallel_models_keep_their_blocks_together() {
    let models: Vec<(String, String)> = (0..4)
        .map(|i| {
            (
                format!("m{i}"),
                format!("SELECT * FROM nums WHERE grp = {i}"),
            )
        })
        .collect();
    let refs: Vec<(&str, &str)> = models
        .iter()
        .map(|(n, s)| (n.as_str(), s.as_str()))
        .collect();
    let project = project_with(&refs).await;
    let text = stdout_of(&project, &["run", "--analyze", "-j", "4"]);
    let lines: Vec<&str> = text.lines().collect();
    let run_lines: Vec<usize> = (0..4)
        .map(|i| {
            lines
                .iter()
                .position(|l| {
                    l.starts_with(&format!("✓ m{i} "))
                        || l.contains(&format!(" m{i} ")) && l.contains("rows")
                })
                .unwrap_or_else(|| panic!("no run line for m{i}\n{text}"))
        })
        .collect();
    for (i, start) in run_lines.iter().enumerate() {
        let end = lines[start + 1..]
            .iter()
            .position(|l| {
                !l.starts_with("── analyze:")
                    && !l.starts_with(' ')
                    && !l.is_empty()
                    && !l.contains("Exec")
            })
            .map_or(lines.len(), |p| start + 1 + p);
        let mine: Vec<&&str> = lines[*start..end]
            .iter()
            .filter(|l| l.starts_with("── analyze:"))
            .collect();
        assert!(!mine.is_empty(), "m{i}\n{text}");
        assert!(
            mine.iter().all(|l| l.contains(&format!("analyze: m{i} "))),
            "{text}"
        );
    }
    assert_eq!(headers(&text).len(), 4);
}

#[tokio::test]
async fn views_and_skipped_models_print_no_block() {
    let project = project_with(&[
        ("v", "-- pqflow: materialized=view\nSELECT * FROM nums"),
        ("t", "SELECT * FROM v WHERE id < 5"),
    ])
    .await;
    let first = stdout_of(&project, &["run", "--analyze"]);
    assert_eq!(headers(&first), ["── analyze: t · write ──"], "{first}");
    let second = stdout_of(&project, &["run", "--analyze"]);
    assert!(second.contains("- t  up to date"), "{second}");
    assert!(headers(&second).is_empty(), "{second}");
}

#[tokio::test]
async fn a_chunked_write_prints_one_block_per_pass() {
    let project = project_with(&[(
        "chunked",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
         -- pqflow: target_rows_per_file=10\nSELECT * FROM nums WHERE id < 25",
    )])
    .await;
    let text = stdout_of(&project, &["run", "--analyze"]);
    assert_eq!(
        headers(&text),
        [
            "── analyze: chunked · select ──",
            "── analyze: chunked · pass 1 of 3 ──",
            "── analyze: chunked · pass 2 of 3 ──",
            "── analyze: chunked · pass 3 of 3 ──",
        ],
        "{text}"
    );
    let files = std::fs::read_dir(project.path().join("out/chunked"))
        .unwrap()
        .count();
    assert_eq!(files, 3);
}

#[tokio::test]
async fn a_lookback_run_prints_the_select_and_each_rewritten_partition() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    project.write(
        "models/clean.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: partition_by=day\n-- pqflow: lookback=\"3 days\"\n\
         SELECT id, day, amount, ts FROM events",
    );
    let events = |amount: i64| {
        format!(
            "SELECT CAST(value AS BIGINT) AS id, \
             CAST(DATE '2026-01-01' + CAST(value - 1 AS INT) AS DATE) AS day, \
             CAST(value * 10 + CASE WHEN value = 7 THEN {amount} ELSE 0 END AS BIGINT) AS amount, \
             CAST(DATE '2026-01-01' + CAST(value - 1 AS INT) AS TIMESTAMP) AS ts \
             FROM generate_series(1, 7) AS t(value)"
        )
    };
    source(&project, "events", &events(0), 10).await;
    stdout_of(&project, &["run", "--analyze"]);

    source(&project, "events", &events(5), 10).await;
    let text = stdout_of(&project, &["run", "--analyze"]);
    assert_eq!(
        headers(&text),
        [
            "── analyze: clean · select ──",
            "── analyze: clean · partition day=2026-01-07 ──",
        ],
        "{text}"
    );
}

#[test]
fn analyze_conflicts_with_watch() {
    let project = TempProject::new();
    let out = pqflow(&project, &["run", "--analyze", "--watch"]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("cannot be used with") && err.contains("--analyze") && err.contains("--watch"),
        "{err}"
    );
}

#[tokio::test]
async fn a_plain_run_prints_no_analyze_block() {
    let project = project_with(&[("big", "SELECT * FROM nums WHERE id >= 50")]).await;
    let text = stdout_of(&project, &["run"]);
    assert!(headers(&text).is_empty(), "{text}");
}
