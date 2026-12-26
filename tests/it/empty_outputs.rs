//! A model whose SELECT returns no rows still has an output: an empty table with
//! its columns, whatever its layout, which the next run with rows replaces.

use crate::common::{self, Row, TempProject};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef};
use pqflow::internals::event::Events;
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{catalog, checks, compact, inspect, load_project, snapshot};
use std::path::Path;

const PARTITIONED: &str = "-- pqflow: partition_by=day\n";
const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";

const LAYOUTS: [(&str, &str); 9] = [
    ("partitioned", PARTITIONED),
    ("two partitions", "-- pqflow: partition_by=day,country\n"),
    (
        "chunked",
        "-- pqflow: partition_by=day\n-- pqflow: target_rows_per_file=2\n",
    ),
    ("append", APPEND),
    (
        "partitioned append",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: partition_by=day\n",
    ),
    (
        "chunked append",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: target_rows_per_file=2\n",
    ),
    (
        "merge",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
         -- pqflow: unique_key=id\n-- pqflow: partition_by=country\n",
    ),
    (
        "lookback",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n\
         -- pqflow: partition_by=day\n-- pqflow: lookback=1 day\n",
    ),
    (
        "refresh",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n\
         -- pqflow: partition_by=day\n\
         -- pqflow: refresh=[{ within = \"1 day\", every = \"run\" }]\n",
    ),
];

/// Every model leaves out id 0, so these events give it no rows.
const NONE: &[Row] = &[(0, 1, "SE")];
const ROWS: &[Row] = &[(0, 1, "SE"), (1, 1, "SE"), (2, 5, "DE"), (3, 5, "SE")];

/// `m` has the events but id 0, whose `ts` is NULL for id 1; `total` counts `m`.
async fn project(header: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n\
         [tests.m]\nid = [\"not_null\"]\n",
    );
    project.write(
        "models/m.sql",
        &format!(
            "{header}SELECT id, country, CASE WHEN id <> 1 THEN ts END AS ts, \
             CAST(ts AS DATE) AS day FROM events WHERE id > 0"
        ),
    );
    project.write("models/total.sql", "SELECT COUNT(*) AS id FROM m");
    common::write_events(&project, NONE).await;
    project
}

async fn run_with(project: &TempProject, options: RunOptions<'_>) -> Vec<ModelStats> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    runner::run_with(project.path(), &cfg, &dag, &options)
        .await
        .unwrap()
}

async fn run(project: &TempProject) -> Vec<ModelStats> {
    run_with(project, RunOptions::default()).await
}

/// The ids in `table`, in order, and its columns.
async fn read(project: &TempProject, table: &str) -> (Vec<i64>, SchemaRef) {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(project.path(), &cfg, &dag)
        .await
        .unwrap();
    let sql = format!("SELECT * FROM {table} ORDER BY id");
    let df = ctx.sql(&sql).await.unwrap();
    let schema = df.schema().inner().clone();
    let batches = df.collect().await.unwrap();
    let ids = batches
        .iter()
        .flat_map(|b| {
            let ids = b.column_by_name("id").unwrap();
            ids.as_primitive::<Int64Type>().values().to_vec()
        })
        .collect();
    (ids, schema)
}

async fn assert_ids(project: &TempProject, ids: &[i64], layout: &str) {
    assert_eq!(read(project, "m").await.0, ids, "{layout}");
    let total = read(project, "total").await.0;
    assert_eq!(total, [ids.len() as i64], "{layout}");
}

fn files(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.push(path.display().to_string());
        }
    }
    found.sort();
    found
}

#[tokio::test]
async fn a_first_run_without_rows_leaves_an_empty_table() {
    for (layout, header) in LAYOUTS {
        let project = project(header).await;
        let stats = run(&project).await;
        assert_eq!(stats.len(), 2, "{layout}");
        assert!(stats[0].rows_written == 0 && stats[0].bytes > 0, "{layout}");

        assert_ids(&project, &[], layout).await;
        let (_, schema) = read(&project, "m").await;
        assert_eq!(schema.fields().len(), 4, "{layout}");
        for (column, data_type) in [("id", DataType::Int64), ("day", DataType::Date32)] {
            let field = schema.field_with_name(column).unwrap();
            assert_eq!(field.data_type(), &data_type, "{layout}: {column}");
        }
    }
}

#[tokio::test]
async fn the_next_run_with_rows_is_like_a_first_run() {
    for (layout, header) in LAYOUTS {
        let project = project(header).await;
        run(&project).await;
        run(&project).await;
        common::write_events(&project, ROWS).await;
        run(&project).await;

        // Id 1 has no `ts`, so an append would have left it out.
        assert_ids(&project, &[1, 2, 3], layout).await;
        for file in files(&project.path().join("out/m")) {
            let empty =
                file.contains("__HIVE_DEFAULT_PARTITION__") || file.ends_with("empty.parquet");
            assert!(!empty, "{layout}: {file}");
        }
    }
}

#[tokio::test]
async fn a_full_refresh_without_rows_empties_the_table() {
    // `refresh` models keep the partitions no tier reaches.
    for (layout, header) in LAYOUTS.into_iter().filter(|(l, _)| *l != "refresh") {
        let project = project(header).await;
        common::write_events(&project, ROWS).await;
        run(&project).await;
        assert_ids(&project, &[1, 2, 3], layout).await;

        common::write_events(&project, NONE).await;
        let options = RunOptions {
            full_refresh: true,
            ..RunOptions::default()
        };
        run_with(&project, options).await;
        assert_ids(&project, &[], layout).await;
    }
}

#[tokio::test]
async fn an_unchanged_empty_model_is_skipped() {
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    for (layout, header) in LAYOUTS.into_iter().filter(|(l, _)| *l != "refresh") {
        let project = project(header).await;
        assert_eq!(run_with(&project, options.clone()).await.len(), 2);
        let again = run_with(&project, options.clone()).await;
        assert!(again.is_empty(), "{layout}");
    }
}

#[tokio::test]
async fn an_append_without_rows_adds_no_file() {
    for (layout, header) in LAYOUTS.into_iter().filter(|(l, _)| l.ends_with("append")) {
        let project = project(header).await;
        common::write_events(&project, ROWS).await;
        run(&project).await;
        let before = files(&project.path().join("out/m"));
        run(&project).await;
        assert_eq!(files(&project.path().join("out/m")), before, "{layout}");
    }
}

#[tokio::test]
async fn other_commands_take_an_empty_output_as_built() {
    for (layout, header) in LAYOUTS {
        let project = project(header).await;
        run(&project).await;
        let path = project.path();
        let (cfg, dag) = load_project(path).unwrap();

        let outcomes = checks::run(path, &cfg, &dag).await.unwrap();
        assert!(outcomes.iter().all(|o| o.passed()), "{layout}");
        let report = inspect::inspect(path, &cfg, &dag, "m").await.unwrap();
        inspect::render(&report);
        inspect::to_json(&report).unwrap();
        let catalog = catalog::catalog(path, &cfg, &dag).await.unwrap();
        let json = catalog::to_json(&catalog).unwrap();
        assert!(json.contains("\"built\": true"), "{layout}: {json}");
        assert!(!json.contains("\"built\": false"), "{layout}: {json}");
        compact::compact(path, &cfg, &dag, Some("m"), &Events::default())
            .await
            .unwrap();
        assert_ids(&project, &[], layout).await;

        let selected = ["total".to_string()].into();
        let options = RunOptions {
            selected: Some(&selected),
            ..RunOptions::default()
        };
        assert_eq!(run_with(&project, options).await.len(), 1, "{layout}");
    }
}

#[tokio::test]
async fn rollback_brings_back_the_rows_an_empty_run_replaced() {
    let project = project(&format!("{PARTITIONED}-- pqflow: keep_snapshots=1\n")).await;
    common::write_events(&project, ROWS).await;
    run(&project).await;
    common::write_events(&project, NONE).await;
    run(&project).await;
    assert_ids(&project, &[], "after the empty run").await;

    let (cfg, dag) = load_project(project.path()).unwrap();
    snapshot::rollback(project.path(), &cfg, &dag, "m", &Events::default())
        .await
        .unwrap();
    assert_eq!(read(&project, "m").await.0, [1, 2, 3]);
}

#[tokio::test]
async fn a_partition_column_may_have_a_name_paths_escape() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"my out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    project.write(
        "models/m.sql",
        "-- pqflow: partition_by=The day.1\n\
         SELECT id, CAST(ts AS DATE) AS \"The day.1\" FROM events WHERE id > 0",
    );
    common::write_events(&project, NONE).await;
    run(&project).await;
    assert!(read(&project, "m").await.0.is_empty());
    common::write_events(&project, ROWS).await;
    run(&project).await;
    assert_eq!(read(&project, "m").await.0, [1, 2, 3]);
}
