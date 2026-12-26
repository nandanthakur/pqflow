use crate::common::TempProject;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::basic::{LogicalType, TimeUnit as ParquetUnit};
use datafusion::prelude::*;
use pqflow::internals::compact::compact;
use pqflow::internals::event::Events;
use pqflow::internals::load_project;
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use std::path::{Path, PathBuf};

/// The text and seconds-timestamp columns of the source: `label` reads back as
/// a view, `ts` as `Timestamp(Second)`.
const SRC: &str = "SELECT * FROM (VALUES (1, 'a', 'x'), (2, 'b', 'x'), (3, 'c', 'y'), \
                   (4, 'd', 'y'), (5, 'e', 'y')) AS t(id, label, country)";

async fn copy(sql: &str, path: &Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(path);
    let sql = format!("COPY ({sql}) TO '{}' STORED AS PARQUET", path.display());
    SessionContext::new()
        .sql(&sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

/// A source `src` of `SRC` plus `ts`, the id as seconds since the epoch.
async fn project(model: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n",
    );
    project.write("models/m.sql", model);
    write_src(&project, 5).await;
    project
}

/// `rows` of the source: ids `1..=rows`, `ts` the id in seconds, `day` a date.
async fn write_src(project: &TempProject, rows: i64) {
    let sql = format!(
        "SELECT id, label, country, to_timestamp_seconds(id) AS ts, \
         DATE '2026-01-01' + CAST(id AS INT) AS day FROM ({SRC}) WHERE id <= {rows}"
    );
    copy(&sql, &project.path().join("data/src.parquet")).await;
}

async fn run(project: &TempProject) -> anyhow::Result<Vec<ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await
}

/// The first column of `sql`, read through pqflow, as text.
async fn query(project: &TempProject, sql: &str) -> Vec<String> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(project.path(), &cfg, &dag)
        .await
        .unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows())
                .map(|i| array_value_to_string(b.column(0), i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(parquet_files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            files.push(path);
        }
    }
    files.sort();
    files
}

fn metadata(file: &Path) -> ArrowReaderMetadata {
    let file = std::fs::File::open(file).unwrap();
    ArrowReaderMetadata::load(&file, ArrowReaderOptions::default()).unwrap()
}

fn embedded(file: &Path) -> SchemaRef {
    metadata(file).schema().clone()
}

/// The Parquet logical type of the leaf column at `path`.
fn logical_type(file: &Path, path: &str) -> Option<LogicalType> {
    let metadata = metadata(file);
    let schema = metadata.metadata().file_metadata().schema_descr_ptr();
    let column = schema
        .columns()
        .iter()
        .find(|c| c.path().string() == path)
        .unwrap_or_else(|| panic!("no column {path} in {}", file.display()));
    column.logical_type_ref().cloned()
}

fn is_millis_timestamp(t: &Option<LogicalType>) -> bool {
    matches!(
        t,
        Some(LogicalType::Timestamp(t)) if t.unit == ParquetUnit::MILLIS
    )
}

/// Every data type in `t`, nested ones included.
fn leaves(t: &DataType, out: &mut Vec<DataType>) {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            leaves(f.data_type(), out)
        }
        DataType::Map(f, _) => leaves(f.data_type(), out),
        DataType::Struct(fields) => fields.iter().for_each(|f| leaves(f.data_type(), out)),
        other => out.push(other.clone()),
    }
}

/// The file has no view type, and `ts` is a millisecond TIMESTAMP in both the
/// embedded Arrow schema and the Parquet schema.
fn assert_portable(file: &Path) {
    let schema = embedded(file);
    let mut types = Vec::new();
    schema
        .fields()
        .iter()
        .for_each(|f| leaves(f.data_type(), &mut types));
    for t in &types {
        assert!(
            !matches!(t, DataType::Utf8View | DataType::BinaryView),
            "{}: {t}",
            file.display()
        );
    }
    assert_eq!(
        schema.field_with_name("label").unwrap().data_type(),
        &DataType::Utf8,
        "{}",
        file.display()
    );
    assert_eq!(
        schema.field_with_name("ts").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, None),
        "{}",
        file.display()
    );
    let logical = logical_type(file, "ts");
    assert!(
        is_millis_timestamp(&logical),
        "{}: {logical:?}",
        file.display()
    );
}

fn assert_all_portable(dir: &Path, count: usize) {
    let files = parquet_files(dir);
    assert_eq!(files.len(), count, "{files:?}");
    files.iter().for_each(|f| assert_portable(f));
}

/// `id, label, ts` of every row under `dir`, sorted by id.
async fn rows(dir: &Path, partitioned: bool) -> Vec<(i64, String, String)> {
    let ctx = SessionContext::new();
    let options = if partitioned {
        ParquetReadOptions::default()
            .table_partition_cols(vec![("country".to_string(), DataType::Utf8)])
    } else {
        ParquetReadOptions::default()
    };
    let url = format!("{}/", dir.display());
    let df = ctx.read_parquet(url, options).await.unwrap();
    ctx.register_table("t", df.into_view()).unwrap();
    let batches = ctx
        .sql("SELECT id, CAST(label AS VARCHAR), CAST(ts AS VARCHAR) FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let ids = b.column(0).as_primitive::<Int64Type>();
            let labels = b.column(1).as_string_view();
            let times = b.column(2).as_string_view();
            (0..b.num_rows())
                .map(|i| (ids.value(i), labels.value(i).into(), times.value(i).into()))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn a_whole_output_has_portable_types() {
    let project = project("SELECT id, label, ts FROM src").await;
    run(&project).await.unwrap();
    assert_all_portable(&project.path().join("out"), 1);
}

#[tokio::test]
async fn a_partitioned_output_has_portable_types_in_every_file() {
    let project =
        project("-- pqflow: partition_by=country\nSELECT id, label, ts, country FROM src").await;
    run(&project).await.unwrap();
    assert_all_portable(&project.path().join("out/m"), 2);
}

#[tokio::test]
async fn a_chunked_output_has_portable_types_in_every_file() {
    let project = project("-- pqflow: partition_by=country\n-- pqflow: target_rows_per_file=2\nSELECT id, label, ts, country FROM src").await;
    run(&project).await.unwrap();
    assert_all_portable(&project.path().join("out"), 3);
}

#[tokio::test]
async fn a_chunked_empty_output_has_portable_types() {
    let project =
        project(&format!("{INCREMENTAL}-- pqflow: target_rows_per_file=2\nSELECT id, label, ts FROM src WHERE id > 99"))
            .await;
    run(&project).await.unwrap();
    assert_all_portable(&project.path().join("out"), 1);
}

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n";
const TIERS: &str = r#"[{ within = "5 days", every = "run" }]"#;

#[tokio::test]
async fn appended_and_compacted_files_have_portable_types() {
    let project = project(&format!(
        "{INCREMENTAL}-- pqflow: partition_by=country\nSELECT id, label, ts, country FROM src"
    ))
    .await;
    write_src(&project, 3).await;
    run(&project).await.unwrap();
    write_src(&project, 5).await;
    run(&project).await.unwrap();
    let out = project.path().join("out/m");
    assert_all_portable(&out, 3);

    let before = rows(&out, true).await;
    assert_eq!(before.len(), 5);
    let (cfg, dag) = load_project(project.path()).unwrap();
    compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();
    assert_all_portable(&out, 2);
    assert_eq!(rows(&out, true).await, before);
}

#[tokio::test]
async fn seconds_become_milliseconds_without_changing_the_value() {
    let project = project("SELECT id, label, ts FROM src").await;
    run(&project).await.unwrap();
    let rows = rows(&project.path().join("out"), false).await;
    assert_eq!(rows[2], (3, "c".into(), "1970-01-01T00:00:03".into()));
}

#[tokio::test]
async fn nested_columns_are_written_with_portable_types() {
    let project = project(
        "SELECT id, label, ts, \
         make_array(arrow_cast(label, 'Utf8View')) AS tags, \
         make_array(ts) AS times, \
         named_struct('name', arrow_cast(label, 'Utf8View'), 'at', ts) AS info \
         FROM src",
    )
    .await;
    run(&project).await.unwrap();
    let files = parquet_files(&project.path().join("out"));
    let schema = embedded(&files[0]);
    let text = |name: &str| {
        schema
            .field_with_name(name)
            .unwrap()
            .data_type()
            .to_string()
    };
    assert!(
        text("tags").contains("Utf8") && !text("tags").contains("Utf8View"),
        "{}",
        text("tags")
    );
    assert!(
        text("times").contains("Timestamp(ms)") || text("times").contains("Timestamp(Millisecond"),
        "{}",
        text("times")
    );
    let info = text("info");
    assert!(
        !info.contains("Utf8View") && !info.contains("Second") && !info.contains("Timestamp(s"),
        "{info}"
    );
    assert!(
        info.contains("Utf8")
            && (info.contains("Timestamp(ms") || info.contains("Timestamp(Millisecond")),
        "{info}"
    );
    assert_portable(&files[0]);
}

#[tokio::test]
async fn a_time_zone_is_kept() {
    let project = project(
        "SELECT id, label, arrow_cast(ts, 'Timestamp(Second, Some(\"UTC\"))') AS ts FROM src",
    )
    .await;
    run(&project).await.unwrap();
    let files = parquet_files(&project.path().join("out"));
    assert_eq!(
        embedded(&files[0])
            .field_with_name("ts")
            .unwrap()
            .data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
    );
    assert!(is_millis_timestamp(&logical_type(&files[0], "ts")));
}

/// An output as the previous version wrote it: view text and, when `seconds`,
/// a seconds timestamp, as one file of the model's directory.
async fn old_output(project: &TempProject, subdir: &str, ids: &str, seconds: bool) {
    let ts = if seconds {
        "to_timestamp_seconds(id)"
    } else {
        "to_timestamp_millis(id * 1000)"
    };
    let sql = format!(
        "SELECT id, arrow_cast(label, 'Utf8View') AS label, {ts} AS ts \
         FROM ({SRC}) WHERE id IN ({ids})"
    );
    let file = project
        .path()
        .join("out/m")
        .join(subdir)
        .join("old.parquet");
    copy(&sql, &file).await;
    let schema = embedded(&file);
    assert_eq!(
        schema.field_with_name("label").unwrap().data_type(),
        &DataType::Utf8View
    );
}

#[tokio::test]
async fn text_appends_to_an_output_written_with_views() {
    let project = project(&format!("{INCREMENTAL}SELECT id, label, ts FROM src")).await;
    old_output(&project, "", "1, 2", false).await;
    run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    let labels = query(&project, "SELECT label FROM m ORDER BY id").await;
    assert_eq!(labels, ["a", "b", "c", "d", "e"]);

    // The appended file is portable; `compact` makes the rest so.
    let out = project.path().join("out/m");
    let files = parquet_files(&out);
    assert_eq!(files.len(), 2);
    let new = files.iter().find(|f| !f.ends_with("old.parquet")).unwrap();
    assert_portable(new);
    let (cfg, dag) = load_project(project.path()).unwrap();
    compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();
    assert_all_portable(&out, 1);
    let labels = query(&project, "SELECT label FROM m ORDER BY id").await;
    assert_eq!(labels, ["a", "b", "c", "d", "e"]);
}

#[tokio::test]
async fn a_downstream_model_reads_an_output_with_old_and_new_files() {
    let project = project(&format!("{INCREMENTAL}SELECT id, label, ts FROM src")).await;
    project.write("models/n.sql", "SELECT label FROM m WHERE label > 'a'");
    old_output(&project, "", "1, 2", false).await;
    run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    let labels = query(&project, "SELECT label FROM n ORDER BY label").await;
    assert_eq!(labels, ["b", "c", "d", "e"]);
}

#[tokio::test]
async fn nested_text_appends_to_an_output_written_with_views() {
    let select = "SELECT id, make_array(arrow_cast(label, 'Utf8View')) AS tags";
    let project = project(&format!("{INCREMENTAL}{select} FROM src")).await;
    let old = project.path().join("out/m/old.parquet");
    copy(&format!("{select} FROM ({SRC}) WHERE id <= 2"), &old).await;
    run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    let tags = query(&project, "SELECT tags[1] FROM m ORDER BY id").await;
    assert_eq!(tags, ["a", "b", "c", "d", "e"]);
}

#[tokio::test]
async fn a_new_column_appends_to_an_output_written_with_views() {
    let project = project(&format!(
        "{INCREMENTAL}-- pqflow: on_schema_change=append_new_columns\n\
         SELECT id, label, ts, country FROM src"
    ))
    .await;
    old_output(&project, "", "1, 2", false).await;
    run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    let countries = query(
        &project,
        "SELECT COALESCE(country, 'none') FROM m ORDER BY id",
    )
    .await;
    assert_eq!(countries, ["none", "none", "y", "y", "y"]);
}

/// Every day of the source as its own old-format partition.
async fn old_partitions(project: &TempProject) {
    for id in 1..=5 {
        let day = format!("day=2026-01-{:02}", id + 1);
        old_output(project, &day, &id.to_string(), false).await;
    }
}

const BY_DAY: &str = "SELECT id, label, to_timestamp_millis(id * 1000) AS ts, day FROM src";

#[tokio::test]
async fn lookback_rewrites_only_changed_partitions_of_an_old_output() {
    let header = "-- pqflow: partition_by=day\n-- pqflow: lookback=\"30 days\"\n";
    let header =
        format!("-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n{header}");
    let project = project(&format!("{header}{BY_DAY}")).await;
    old_partitions(&project).await;
    let stats = run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(stats[0].partitions, Some((0, 5)));

    let changed = BY_DAY.replace(
        "label,",
        "CASE WHEN id = 5 THEN 'E' ELSE label END AS label,",
    );
    project.write("models/m.sql", &format!("{header}{changed}"));
    let stats = run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(stats[0].partitions, Some((1, 5)));
    let labels = query(&project, "SELECT label FROM m ORDER BY id").await;
    assert_eq!(labels, ["a", "b", "c", "d", "E"]);
}

#[tokio::test]
async fn refresh_keeps_unchanged_partitions_of_an_old_output() {
    let project = project(&format!(
        "{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: refresh={TIERS}\n{BY_DAY}"
    ))
    .await;
    old_partitions(&project).await;
    let stats = run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(stats[0].refresh, Some((5, 0)));
}

#[tokio::test]
async fn gen_data_writes_portable_types() {
    let project = TempProject::new();
    pqflow::internals::gen::generate(project.path(), 10, 3)
        .await
        .unwrap();
    let orders = project.path().join("data/orders.parquet");
    assert!(is_millis_timestamp(&logical_type(&orders, "order_ts")));
    for file in parquet_files(&project.path().join("data")) {
        for field in embedded(&file).fields() {
            assert_ne!(field.data_type(), &DataType::Utf8View, "{field}");
        }
    }
}

async fn old_seconds_error(model: &str, subdir: &str, remedy: &str) {
    let project = project(model).await;
    old_output(&project, subdir, "1", true).await;
    let err = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        err.contains("column 'ts' changed type") && err.contains(remedy),
        "{err}"
    );
    assert!(
        err.contains("Timestamp(ms)") || err.contains("Timestamp(Millisecond"),
        "{err}"
    );
    let out = project.path().join("out/m");
    assert_eq!(parquet_files(&out), [out.join(subdir).join("old.parquet")]);
}

#[tokio::test]
async fn an_old_seconds_timestamp_fails_an_append_with_the_full_refresh_hint() {
    old_seconds_error(
        &format!("{INCREMENTAL}SELECT id, label, ts FROM src"),
        "",
        "--full-refresh",
    )
    .await;
}

#[tokio::test]
async fn compacting_an_old_seconds_timestamp_lets_it_append() {
    let project = project(&format!("{INCREMENTAL}SELECT id, label, ts FROM src")).await;
    old_output(&project, "", "1, 2", true).await;
    let (cfg, dag) = load_project(project.path()).unwrap();
    compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();
    run(&project).await.unwrap_or_else(|e| panic!("{e:?}"));
    let out = project.path().join("out/m");
    assert_all_portable(&out, 2);
    let times: Vec<String> = rows(&out, false).await.into_iter().map(|r| r.2).collect();
    let expected: Vec<String> = (1..=5).map(|s| format!("1970-01-01T00:00:0{s}")).collect();
    assert_eq!(times, expected);
}

#[tokio::test]
async fn an_old_seconds_timestamp_fails_a_lookback_run_with_the_full_refresh_hint() {
    old_seconds_error(
        &format!("{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: lookback=\"3 days\"\nSELECT id, label, ts, day FROM src"),
        "day=2026-01-02",
        "--full-refresh",
    )
    .await;
}

#[tokio::test]
async fn an_old_seconds_timestamp_fails_a_merge_with_the_full_refresh_hint() {
    old_seconds_error(
        &format!("{INCREMENTAL}-- pqflow: unique_key=id\nSELECT id, label, ts FROM src"),
        "",
        "--full-refresh",
    )
    .await;
}

#[tokio::test]
async fn an_old_seconds_timestamp_fails_a_refresh_run_with_the_delete_hint() {
    old_seconds_error(
        &format!("{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: refresh={TIERS}\nSELECT id, label, ts, day FROM src"),
        "day=2026-01-02",
        "delete",
    )
    .await;
}
