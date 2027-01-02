use crate::common::TempProject;
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::*;
use pqflow::internals::compact::compact;
use pqflow::internals::dag::SortKey;
use pqflow::internals::event::Events;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::path::{Path, PathBuf};

/// (id, k, day of January 2026); `k` may be NULL.
type Row = (i64, Option<i64>, u32);

async fn write_src(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/src.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, k, day)| {
            let k = k.map_or("CAST(NULL AS BIGINT)".to_string(), |k| k.to_string());
            format!("({id}, {k}, DATE '2026-01-{day:02}', TIMESTAMP '2026-01-{day:02} 00:00:00')")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, k, day, ts)) TO '{}' STORED AS PARQUET",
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

/// Unordered rows with a NULL, spread over days.
fn rows() -> Vec<Row> {
    vec![
        (1, Some(5), 1),
        (2, None, 2),
        (3, Some(2), 1),
        (4, Some(9), 2),
        (5, Some(2), 3),
        (6, None, 1),
        (7, Some(7), 3),
        (8, Some(1), 2),
    ]
}

async fn project(top: &str, models: &[(&str, &str)], data: &[Row]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n{top}\n[sources]\nsrc = \"data/src.parquet\"\n"),
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_src(&project, data).await;
    project
}

fn skipping() -> RunOptions<'static> {
    RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    }
}

async fn run(project: &TempProject) -> anyhow::Result<Vec<pqflow::internals::report::ModelStats>> {
    let loaded = load_project(project.path())?;
    runner::run_with(&Work::on(&loaded), &skipping()).await
}

fn load_error(project: &TempProject) -> String {
    format!("{:#}", load_project(project.path()).unwrap_err())
}

fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            found.push(path);
        }
    }
    found.sort();
    found
}

/// `(id, k)` of every row of one file, in file order.
async fn read(path: &Path) -> Vec<(i64, Option<i64>)> {
    let batches = SessionContext::new()
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .select_columns(&["id", "k"])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for b in &batches {
        let id = b.column(0).as_primitive::<Int64Type>();
        let k = b.column(1).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            out.push((id.value(i), (!k.is_null(i)).then(|| k.value(i))));
        }
    }
    out
}

/// ASC on `k` (NULLs last), then `id` DESC.
fn in_order(rows: &[(i64, Option<i64>)]) -> bool {
    let key = |r: &(i64, Option<i64>)| (r.1.is_none(), r.1, std::cmp::Reverse(r.0));
    rows.windows(2).all(|w| key(&w[0]) <= key(&w[1]))
}

fn plain() -> String {
    format!("{SELECT}\n")
}

const SORT: &str = "sort_by = [\"k\", \"id DESC\"]";
const SELECT: &str = "SELECT id, k, day, ts FROM src";

fn model(header: &str) -> String {
    format!("-- pqflow: {header}\n{SELECT}\n")
}

#[tokio::test]
async fn header_and_config_forms_load() {
    let p = project(
        "",
        &[("a", &model("sort_by = [\"day\", \"id DESC\"]"))],
        &rows(),
    )
    .await;
    let loaded = load_project(p.path()).unwrap();
    let key = |column: &str, descending| SortKey {
        column: column.into(),
        descending,
    };
    let want = vec![key("day", false), key("id", true)];
    assert_eq!(loaded.dag().get("a").unwrap().sort_by, want);

    let p = project("", &[("a", &model("sort_by = day,id desc"))], &rows()).await;
    assert_eq!(
        load_project(p.path())
            .unwrap()
            .dag()
            .get("a")
            .unwrap()
            .sort_by,
        want
    );

    let p = project(
        "[models.a]\nsort_by = [\"day\", \"id DESC\"]\n",
        &[("a", SELECT)],
        &rows(),
    )
    .await;
    assert_eq!(
        load_project(p.path())
            .unwrap()
            .dag()
            .get("a")
            .unwrap()
            .sort_by,
        want
    );
}

#[tokio::test]
async fn header_and_config_together_fail() {
    let p = project(
        "[models.a]\nsort_by = [\"id\"]\n",
        &[("a", &model("sort_by = id"))],
        &rows(),
    )
    .await;
    let e = load_error(&p);
    assert!(e.contains("'a'") && e.contains("sort_by"), "{e}");
}

#[tokio::test]
async fn a_view_cannot_sort() {
    let p = project(
        "",
        &[("a", &model("materialized = view\n-- pqflow: sort_by = id"))],
        &rows(),
    )
    .await;
    let e = load_error(&p);
    assert!(
        e.contains("model 'a' is a view and cannot set sort_by"),
        "{e}"
    );
}

#[tokio::test]
async fn bad_entries_fail_naming_the_model() {
    for (setting, want) in [
        ("[\"id SIDEWAYS\"]", "SIDEWAYS"),
        ("[\"\"]", "empty sort_by entry"),
        ("[\" DESC\"]", "empty sort_by entry"),
        ("[]", "sort_by with no columns"),
    ] {
        let p = project(
            &format!("[models.a]\nsort_by = {setting}\n"),
            &[("a", SELECT)],
            &rows(),
        )
        .await;
        let e = load_error(&p);
        assert!(
            e.contains("model 'a'") && e.contains(want),
            "{setting}: {e}"
        );
    }
    // The header spells an empty list too.
    let p = project("", &[("a", &model("sort_by = []"))], &rows()).await;
    assert!(load_error(&p).contains("'a'"), "{}", load_error(&p));
}

#[tokio::test]
async fn single_file_output_is_sorted() {
    let p = project("", &[("a", &model(SORT))], &rows()).await;
    run(&p).await.unwrap();
    let got = read(&p.path().join("out/a.parquet")).await;
    assert_eq!(got.len(), 8);
    assert!(in_order(&got), "{got:?}");
    // ASC puts the NULLs last; the NULL rows are ordered by id DESC.
    assert_eq!(&got[6..], &[(6, None), (2, None)]);
}

#[tokio::test]
async fn desc_puts_nulls_first() {
    let p = project("", &[("a", &model("sort_by = \"k DESC\""))], &rows()).await;
    run(&p).await.unwrap();
    let got = read(&p.path().join("out/a.parquet")).await;
    assert!(got[..2].iter().all(|r| r.1.is_none()), "{got:?}");
    assert_eq!(got[2].1, Some(9));
}

#[tokio::test]
async fn partition_files_are_sorted() {
    let p = project(
        "",
        &[(
            "a",
            &model(&format!("partition_by = day\n-- pqflow: {SORT}")),
        )],
        &rows(),
    )
    .await;
    run(&p).await.unwrap();
    let found = files(&p.path().join("out/a"));
    assert_eq!(found.len(), 3);
    for f in found {
        let got = read(&f).await;
        assert!(in_order(&got), "{f:?}: {got:?}");
    }
}

#[tokio::test]
async fn chunks_are_sorted_and_contiguous() {
    let header = format!(
        "materialized = incremental\n-- pqflow: updated_at = ts\n-- pqflow: target_rows_per_file = 3\n-- pqflow: {SORT}"
    );
    let p = project("", &[("a", &model(&header))], &rows()).await;
    run(&p).await.unwrap();
    let found = files(&p.path().join("out/a"));
    assert!(found.len() >= 3, "{found:?}");
    let mut all = Vec::new();
    for f in &found {
        let got = read(f).await;
        assert!(in_order(&got), "{f:?}: {got:?}");
        all.push(got);
    }
    // Every row of one chunk sorts before every row of the next.
    all.sort_by_key(|c| (c[0].1.is_none(), c[0].1, std::cmp::Reverse(c[0].0)));
    let flat: Vec<_> = all.concat();
    assert!(in_order(&flat), "{flat:?}");
}

#[tokio::test]
async fn incremental_append_is_sorted() {
    let header =
        format!("materialized = incremental\n-- pqflow: updated_at = ts\n-- pqflow: {SORT}");
    let p = project("", &[("a", &model(&header))], &rows()[..4]).await;
    run(&p).await.unwrap();
    write_src(
        &p,
        &[
            rows(),
            vec![
                (20, Some(3), 5),
                (21, None, 5),
                (22, Some(1), 6),
                (23, Some(8), 6),
            ],
        ]
        .concat(),
    )
    .await;
    run(&p).await.unwrap();
    let found = files(&p.path().join("out/a"));
    // The first build, the newer rows, and those with the time of the newest one.
    assert_eq!(found.len(), 3);
    for f in found {
        let got = read(&f).await;
        assert!(in_order(&got), "{f:?}: {got:?}");
    }
}

#[tokio::test]
async fn compact_keeps_files_sorted() {
    let header = format!("materialized = incremental\n-- pqflow: updated_at = ts\n-- pqflow: partition_by = day\n-- pqflow: {SORT}");
    let p = project("", &[("a", &model(&header))], &rows()[..4]).await;
    run(&p).await.unwrap();
    write_src(
        &p,
        &[
            rows(),
            vec![(20, Some(3), 1), (21, None, 2), (22, Some(1), 3)],
        ]
        .concat(),
    )
    .await;
    run(&p).await.unwrap();
    let loaded = load_project(p.path()).unwrap();
    compact(&loaded, Some("a"), &Events::default())
        .await
        .unwrap();
    let found = files(&p.path().join("out/a"));
    assert_eq!(found.len(), 3);
    for f in found {
        let got = read(&f).await;
        assert!(in_order(&got), "{f:?}: {got:?}");
    }
}

#[tokio::test]
async fn lookback_rewrite_is_sorted() {
    let header = format!("materialized = incremental\n-- pqflow: updated_at = ts\n-- pqflow: partition_by = day\n-- pqflow: lookback = 5 days\n-- pqflow: {SORT}");
    let p = project("", &[("a", &model(&header))], &rows()).await;
    run(&p).await.unwrap();
    let mut changed = rows();
    changed.push((30, Some(4), 2));
    changed.push((31, None, 2));
    write_src(&p, &changed).await;
    run(&p).await.unwrap();
    let found = files(&p.path().join("out/a"));
    assert!(found
        .iter()
        .any(|f| f.to_string_lossy().contains("day=2026-01-02")));
    let mut seen = 0;
    for f in found {
        let got = read(&f).await;
        seen += got.len();
        assert!(in_order(&got), "{f:?}: {got:?}");
    }
    assert_eq!(seen, 10);
}

const DOWN: &str = "SELECT * FROM a ORDER BY k";

async fn plan(p: &TempProject) -> String {
    let loaded = load_project(p.path()).unwrap();
    runner::explain(&Work::on(&loaded), "b").await.unwrap()
}

#[tokio::test]
async fn single_file_claim_skips_the_sort() {
    let p = project("", &[("a", &model("sort_by = k")), ("b", DOWN)], &rows()).await;
    run(&p).await.unwrap();
    assert!(!plan(&p).await.contains("SortExec"), "{}", plan(&p).await);
}

/// DataFusion writes each file's sort order into its footer and merges the
/// files on read, so a partitioned output sorts by its own column without a
/// `SortExec`, and by any other column with one.
#[tokio::test]
async fn partitioned_output_has_no_table_wide_claim() {
    let header = "partition_by = day\n-- pqflow: sort_by = k";
    let p = project("", &[("a", &model(header)), ("b", DOWN)], &rows()).await;
    run(&p).await.unwrap();
    assert!(!plan(&p).await.contains("SortExec"), "{}", plan(&p).await);
    assert!(plan(&p).await.contains("SortPreservingMergeExec"));
    p.write("models/b.sql", "SELECT * FROM a ORDER BY id");
    assert!(plan(&p).await.contains("SortExec"), "{}", plan(&p).await);
}

#[tokio::test]
async fn results_do_not_depend_on_the_claim() {
    let sorted = project("", &[("a", &model("sort_by = k")), ("b", DOWN)], &rows()).await;
    let plain = project("", &[("a", &plain()), ("b", DOWN)], &rows()).await;
    run(&sorted).await.unwrap();
    run(&plain).await.unwrap();
    let ks = |p: &TempProject| {
        let path = p.path().join("out/b.parquet");
        async move {
            read(&path)
                .await
                .into_iter()
                .map(|r| r.1)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(ks(&sorted).await, ks(&plain).await);
}

#[tokio::test]
async fn missing_sort_column_keeps_the_old_output() {
    let p = project("", &[("a", &model("sort_by = k"))], &rows()).await;
    run(&p).await.unwrap();
    p.write(
        "models/a.sql",
        "-- pqflow: sort_by = k\nSELECT id, day FROM src",
    );
    let e = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        e.contains("model 'a' sorts by 'k', which is not one of its columns"),
        "{e}"
    );
    assert_eq!(read(&p.path().join("out/a.parquet")).await.len(), 8);
}

#[tokio::test]
async fn changing_sort_by_rebuilds() {
    let p = project("[models.a]\nsort_by = [\"k\"]\n", &[("a", SELECT)], &rows()).await;
    assert_eq!(run(&p).await.unwrap().len(), 1);
    assert!(run(&p).await.unwrap().is_empty());
    let toml = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write("pqflow.toml", &toml.replace("[\"k\"]", "[\"k DESC\"]"));
    assert_eq!(run(&p).await.unwrap().len(), 1);
}

#[tokio::test]
async fn stale_state_carries_no_claim() {
    let p = project(
        "[models.a]\nsort_by = [\"id\"]\n",
        &[("a", SELECT), ("b", DOWN)],
        &rows(),
    )
    .await;
    run(&p).await.unwrap();
    assert!(plan(&p).await.contains("SortExec"), "{}", plan(&p).await);
    // The file is sorted by `id`; a claim for `k` would skip the sort wrongly.
    let toml = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    p.write("pqflow.toml", &toml.replace("[\"id\"]", "[\"k\"]"));
    assert!(plan(&p).await.contains("SortExec"), "{}", plan(&p).await);
}

#[tokio::test]
async fn catalog_lists_sort_by() {
    let p = project(
        "",
        &[("a", &model("sort_by = [\"k\", \"id DESC\"]")), ("b", DOWN)],
        &rows(),
    )
    .await;
    let loaded = load_project(p.path()).unwrap();
    let json = serde_json::to_value(
        pqflow::internals::catalog::catalog(&Work::on(&loaded))
            .await
            .unwrap(),
    )
    .unwrap();
    let models = json["models"].as_array().unwrap();
    let setting = |name: &str| {
        models.iter().find(|m| m["name"] == name).unwrap()["settings"]["sort_by"].clone()
    };
    assert_eq!(
        setting("a"),
        serde_json::json!([
            { "column": "k", "direction": "ASC" },
            { "column": "id", "direction": "DESC" }
        ])
    );
    assert!(setting("b").is_null());
}

#[tokio::test]
async fn query_and_catalog_work_with_a_corrupt_state_file() {
    let p = project("", &[("a", &model("sort_by = k"))], &rows()).await;
    run(&p).await.unwrap();
    p.write("out/.pqflow-state.toml", "not = [valid");
    let loaded = load_project(p.path()).unwrap();
    let work = Work::on(&loaded);
    let ctx = runner::context_with_models(&work).await.unwrap();
    let count = ctx
        .sql("SELECT * FROM a")
        .await
        .unwrap()
        .count()
        .await
        .unwrap();
    assert_eq!(count, 8);
    let json =
        serde_json::to_value(pqflow::internals::catalog::catalog(&work).await.unwrap()).unwrap();
    assert_eq!(json["models"][0]["built"], true);
}

#[tokio::test]
async fn two_direction_words_are_not_an_empty_entry() {
    let p = project(
        "[models.a]\nsort_by = [\"k DESC DESC\"]\n",
        &[("a", SELECT)],
        &rows(),
    )
    .await;
    let e = load_error(&p);
    assert!(e.contains("model 'a'") && !e.contains("empty"), "{e}");
}
