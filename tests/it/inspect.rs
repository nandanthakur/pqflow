//! `pqflow inspect`: what it reads from an output's footers, and when it
//! suggests a setting.

use crate::common::TempProject;
use object_store::memory::InMemory;
use object_store::ObjectStore;
use pqflow::internals::event::Events;
use pqflow::internals::inspect::{self, Report, NO_SUGGESTIONS};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner;
use pqflow::internals::{compact, load_project};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::SystemTime;

/// `n` rows: an ordered id, a scattered key and text that doesn't compress.
fn rows(n: u32) -> String {
    format!(
        "SELECT value AS id, md5(CAST(value AS VARCHAR)) AS hash, value * 7919 % 10007 AS k \
         FROM generate_series(1, {n})"
    )
}

/// Over the 1 MiB floor below which nothing is suggested.
const BIG: u32 = 60_000;

fn project(output_dir: &str, models: &[(&str, String)]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"{output_dir}\"\n[sources]\n"),
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    project
}

async fn run(project: &TempProject) {
    let (cfg, dag) = load_project(project.path()).unwrap();
    runner::run(project.path(), &cfg, &dag, None).await.unwrap();
}

async fn try_inspect(project: &TempProject, name: &str) -> anyhow::Result<Report> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    inspect::inspect(project.path(), &cfg, &dag, name).await
}

async fn report(project: &TempProject, name: &str) -> Report {
    try_inspect(project, name).await.unwrap()
}

/// Build one model `m` and inspect it.
async fn build(sql: String) -> Report {
    let project = project("out", &[("m", sql)]);
    run(&project).await;
    report(&project, "m").await
}

fn ids(report: &Report) -> Vec<&'static str> {
    report.suggestions.iter().map(|s| s.id).collect()
}

fn setting(report: &Report, id: &str) -> String {
    let found = report.suggestions.iter().find(|s| s.id == id);
    found
        .unwrap_or_else(|| panic!("no {id} in {:?}", ids(report)))
        .setting
        .clone()
}

fn cli(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
async fn a_single_file_reports_its_totals_and_columns() {
    let r = build(rows(BIG)).await;
    assert_eq!(r.kind, "file");
    assert_eq!((r.totals.files, r.totals.rows), (1, u64::from(BIG)));
    assert_eq!(r.totals.row_groups, 1);
    assert_eq!(r.totals.avg_rows_per_file, Some(f64::from(BIG)));

    let names: Vec<&str> = r.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "hash", "k"]);
    let share: f64 = r.columns.iter().map(|c| c.share.unwrap()).sum();
    assert!((share - 100.0).abs() < 0.01, "{share}");
    assert_eq!(r.columns[0].physical_type, "INT64");
    assert_eq!(r.columns[1].logical_type.as_deref(), Some("String"));
    assert!(r.columns.iter().all(|c| c.page_stats && !c.bloom_filter));

    // Ordered pages barely meet; scattered ones all overlap.
    assert_eq!(r.columns[0].overlap.pages, Some(0.0));
    assert_eq!(r.columns[2].overlap.pages, Some(100.0));
    assert_eq!(r.columns[0].overlap.row_groups, None, "one row group");
}

#[tokio::test]
async fn a_partitioned_directory_adds_up_its_files() {
    let project = project(
        "out",
        &[(
            "m",
            format!(
                "-- pqflow: partition_by=part\nSELECT *, id % 4 AS part FROM ({})",
                rows(1000)
            ),
        )],
    );
    run(&project).await;
    let r = report(&project, "m").await;
    let sizes: u64 = files(&project.path().join("out/m"))
        .keys()
        .map(|f| std::fs::metadata(f).unwrap().len())
        .sum();
    assert_eq!(r.kind, "directory");
    assert_eq!((r.totals.files, r.totals.rows), (4, 1000));
    assert_eq!(r.totals.bytes, sizes);
    assert!(r.columns.iter().all(|c| c.name != "part" && c.files == 4));
    // Every partition holds ids from the whole range.
    assert_eq!(r.columns[0].overlap.row_groups, Some(100.0));
}

#[tokio::test]
async fn a_column_added_later_says_how_many_files_have_it() {
    let project = project("out", &[("m", String::new())]);
    let model = |day: u32, extra: &str| {
        format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: on_schema_change=append_new_columns\n\
             SELECT TIMESTAMP '2026-01-0{day} 00:00:00' AS ts{extra}"
        )
    };
    project.write("models/m.sql", &model(1, ""));
    run(&project).await;
    project.write("models/m.sql", &model(2, ", 5 AS extra"));
    run(&project).await;

    let r = report(&project, "m").await;
    let files: Vec<_> = r
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.files))
        .collect();
    assert_eq!(files, [("ts", 2), ("extra", 1)]);
    assert!(inspect::render(&r).contains("extra (in 1 of 2 files)"));
}

#[tokio::test]
async fn many_small_files_suggest_compact_which_settles_it() {
    let project = project(
        "out",
        &[(
            "m",
            format!(
                "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
                 -- pqflow: target_rows_per_file=5000\n{}",
                rows(BIG)
            ),
        )],
    );
    run(&project).await;
    let sql = std::fs::read_to_string(project.path().join("models/m.sql")).unwrap();
    let before = report(&project, "m").await;
    assert_eq!(before.totals.files, 12);
    // The files already hold as many rows as the target allows.
    assert!(!ids(&before).contains(&"many_small_files"));

    project.write(
        "models/m.sql",
        &sql.replace("-- pqflow: target_rows_per_file=5000\n", ""),
    );
    let r = report(&project, "m").await;
    assert_eq!(setting(&r, "many_small_files"), "pqflow compact m");

    let (cfg, dag) = load_project(project.path()).unwrap();
    compact::compact(project.path(), &cfg, &dag, Some("m"), &Events::default())
        .await
        .unwrap();
    let after = report(&project, "m").await;
    assert_eq!(after.totals.files, 1);
    assert!(!ids(&after).contains(&"many_small_files"));
}

#[tokio::test]
async fn one_file_per_partition_does_not_suggest_compact() {
    let r = build(format!(
        "-- pqflow: partition_by=part\nSELECT *, id % 12 AS part FROM ({})",
        rows(BIG)
    ))
    .await;
    assert_eq!(r.totals.files, 12);
    assert!(!ids(&r).contains(&"many_small_files"));
}

#[tokio::test]
async fn an_unsorted_output_asks_which_column_to_sort_by() {
    // Through text, so DataFusion can't tell the series is in order.
    let sql = rows(BIG).replace(
        "value AS id",
        "CAST(CAST(value AS VARCHAR) AS BIGINT) AS id",
    );
    let r = build(sql).await;
    assert_eq!(r.sort.recorded, None);
    let found = r.suggestions.iter().find(|s| s.id == "add_sort_by");
    let found = found.expect("add_sort_by");
    assert!(found.reason.contains("Which column"), "{}", found.reason);
    assert!(found.reason.contains("already in order: id"));
    assert_eq!(found.setting, "sort_by = [\"<that column>\"]");
}

#[tokio::test]
async fn a_sorted_output_reports_its_order_and_is_not_asked_to_sort() {
    let r = build(format!("-- pqflow: sort_by=[\"k DESC\"]\n{}", rows(BIG))).await;
    let order = |sort: &Option<Vec<inspect::SortEntry>>| {
        let key = &sort.as_ref().unwrap()[0];
        (key.column.clone(), key.direction)
    };
    assert_eq!(order(&r.sort.recorded), ("k".to_string(), "DESC"));
    assert_eq!(order(&r.sort.configured), ("k".to_string(), "DESC"));
    assert!(!ids(&r).contains(&"add_sort_by"));
    let k = r.columns.iter().find(|c| c.name == "k").unwrap();
    assert!(k.overlap.pages.unwrap() < 100.0);
}

#[tokio::test]
async fn an_increasing_id_suggests_delta_until_it_is_set() {
    let r = build(rows(BIG)).await;
    // `k` is an integer too, but its pages are in no order.
    assert_eq!(
        setting(&r, "delta_encoding"),
        "encodings = { id = \"delta_binary_packed\" }"
    );
    for encoding in ["delta_binary_packed", "plain"] {
        let r = build(format!(
            "-- pqflow: encodings={{ id = \"{encoding}\" }}\n{}",
            rows(BIG)
        ))
        .await;
        assert!(!ids(&r).contains(&"delta_encoding"), "{encoding}");
    }
}

#[tokio::test]
async fn a_suggested_encoding_can_be_pasted_for_any_column_name() {
    let sql = format!("SELECT id AS \"order id\", hash FROM ({})", rows(BIG));
    let line = setting(&build(sql.clone()).await, "delta_encoding");
    assert_eq!(
        line,
        "encodings = { \"order id\" = \"delta_binary_packed\" }"
    );
    let r = build(format!(
        "-- pqflow: {}\n{sql}",
        line.replacen(" = ", "=", 1)
    ))
    .await;
    assert!(!ids(&r).contains(&"delta_encoding"));
}

#[tokio::test]
async fn a_bloom_filter_on_one_row_group_suggests_smaller_ones() {
    let bloom = format!("-- pqflow: bloom_filter_columns=[\"hash\"]\n{}", rows(BIG));
    let r = build(bloom.clone()).await;
    assert_eq!(
        setting(&r, "smaller_row_groups"),
        "max_row_group_size = 7000"
    );
    let r = build(format!("-- pqflow: max_row_group_size=7000\n{bloom}")).await;
    assert!(r.totals.row_groups > 1);
    assert!(!ids(&r).contains(&"smaller_row_groups"));
}

#[tokio::test]
async fn a_sorted_output_with_large_pages_suggests_smaller_ones() {
    let sorted = format!("-- pqflow: sort_by=[\"k\"]\n{}", rows(120_000));
    let r = build(sorted.clone()).await;
    assert_eq!(setting(&r, "smaller_pages"), "max_page_rows = 5000");
    let r = build(format!(
        "-- pqflow: max_page_rows=5000\n-- pqflow: encodings={{ k = \"dictionary\" }}\n{sorted}"
    ))
    .await;
    assert_eq!(ids(&r), Vec::<&str>::new());
    assert!(inspect::render(&r).contains(NO_SUGGESTIONS));
}

#[tokio::test]
async fn a_small_or_empty_output_gets_no_suggestions() {
    for sql in [rows(1000), format!("{} WHERE value < 0", rows(10))] {
        let r = build(sql).await;
        assert!(r.totals.bytes < 1024 * 1024);
        assert!(r.suggestions.is_empty());
        assert!(inspect::render(&r).ends_with(&format!("{NO_SUGGESTIONS}\n")));
    }
}

#[tokio::test]
async fn unknown_view_and_unbuilt_models_fail_naming_the_model() {
    let project = project(
        "out",
        &[
            ("v", "-- pqflow: materialized=view\nSELECT 1 AS a".into()),
            ("table", "SELECT 1 AS a".into()),
            (
                "dir",
                "-- pqflow: partition_by=a\nSELECT 1 AS a, 2 AS b".into(),
            ),
        ],
    );
    std::fs::create_dir_all(project.path().join("out/dir")).unwrap();
    for (name, text) in [
        ("nope", "unknown model 'nope'"),
        ("v", "model 'v' is a view"),
        ("table", "model 'table' has not been built"),
        ("dir", "model 'dir' has not been built"),
    ] {
        let out = cli(&project, &["inspect", name, "--json"]);
        assert!(!out.status.success(), "{name}");
        assert!(out.stdout.is_empty(), "{name}");
        let error = String::from_utf8(out.stderr).unwrap();
        assert!(error.contains(text), "{name}: {error}");
    }
}

/// Every file under `dir` with its content and modification time.
fn files(dir: &Path) -> BTreeMap<String, (Vec<u8>, SystemTime)> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
            let content = std::fs::read(&path).unwrap();
            found.insert(path.display().to_string(), (content, modified));
        }
    }
    found
}

#[tokio::test]
async fn the_command_prints_the_same_facts_twice_and_changes_nothing() {
    let project = project("out", &[("m", rows(BIG))]);
    run(&project).await;
    let before = files(project.path());

    let text = cli(&project, &["inspect", "m"]);
    let json = cli(&project, &["inspect", "m", "--json"]);
    assert!(text.status.success() && json.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();

    assert!(text.contains("1 file, 60,000 rows, "), "{text}");
    assert_eq!(json["totals"]["rows"], BIG);
    for column in json["columns"].as_array().unwrap() {
        let name = column["name"].as_str().unwrap();
        let share = format!("{:.1}%", column["share"].as_f64().unwrap());
        let line = text.lines().find(|l| l.starts_with(name)).unwrap();
        assert!(line.contains(&share), "{line}");
    }
    let suggestions = json["suggestions"].as_array().unwrap();
    assert!(!suggestions.is_empty());
    for suggestion in suggestions {
        assert!(text.contains(suggestion["reason"].as_str().unwrap()));
        assert!(text.contains(suggestion["setting"].as_str().unwrap()));
    }
    assert_eq!(files(project.path()), before);
}

#[tokio::test]
async fn a_remote_output_reports_what_the_local_one_does() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    use_store(Scheme::S3, "inspect-remote", store);
    let models = [
        ("one", rows(BIG)),
        (
            "many",
            format!(
                "-- pqflow: partition_by=part\nSELECT *, CONCAT('10% ', id % 4) AS part FROM ({})",
                rows(1000)
            ),
        ),
    ];
    let remote = project("s3://inspect-remote/out", &models);
    let local = project("out", &models);
    run(&remote).await;
    run(&local).await;
    for name in ["one", "many"] {
        let (r, l) = (report(&remote, name).await, report(&local, name).await);
        assert_eq!(r.totals.files, l.totals.files);
        assert_eq!(r.totals.rows, l.totals.rows);
        assert_eq!(ids(&r), ids(&l));
        let pages = |r: &Report| -> Vec<_> { r.columns.iter().map(|c| c.overlap.pages).collect() };
        assert_eq!(pages(&r), pages(&l));
    }

    remote.write("models/late.sql", "SELECT 1 AS a");
    let error = try_inspect(&remote, "late").await.err().unwrap();
    assert!(format!("{error:#}").contains("model 'late' has not been built"));
}
