use crate::common::TempProject;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::*;
use pqflow::internals::config::Config;
use pqflow::internals::dag::Dag;
use pqflow::internals::load_project;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::settings::{lookback_days, parse_header};
use std::collections::{BTreeMap, BTreeSet};

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const LOOKBACK: &str = "-- pqflow: partition_by=day\n-- pqflow: lookback=\"3 days\"\n";
const MODEL: &str = "SELECT id, day, amount, ts FROM events";

#[test]
fn parses_lookback_from_header_and_config() {
    let s = parse_header(&format!("{INCREMENTAL}{LOOKBACK}SELECT 1")).unwrap();
    assert_eq!(s.lookback.as_deref(), Some("3 days"));
    assert_eq!(lookback_days("m", &s).unwrap(), Some(3));

    let cfg: Config = toml::from_str(
        "[sources]\n[models.m]\nmaterialized = \"incremental\"\nlookback = \"1 day\"\n",
    )
    .unwrap();
    assert_eq!(
        lookback_days("m", &cfg.models.settings["m"]).unwrap(),
        Some(1)
    );
}

#[test]
fn rejects_lookback_in_header_and_config() {
    let models = BTreeMap::from([(
        "m".to_string(),
        format!("{INCREMENTAL}-- pqflow: lookback=\"3 days\"\nSELECT 1 AS ts"),
    )]);
    let cfg: Config = toml::from_str("[sources]\n[models.m]\nlookback = \"2 days\"\n").unwrap();
    let err = Dag::from_sql(models, &BTreeSet::new())
        .unwrap()
        .with_settings(&cfg.models.settings)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("sets lookback in both its header and [models.m]"),
        "{err}"
    );
}

fn dag_error(sql: &str) -> String {
    let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
    format!("{:#}", Dag::from_sql(models, &BTreeSet::new()).unwrap_err())
}

#[test]
fn rejects_invalid_lookback() {
    for value in [
        "3 weeks",
        "0 days",
        "x days",
        "3",
        "3 days ago",
        "2 day",
        "+3 days",
        "3000000000 days",
    ] {
        let err = dag_error(&format!(
            "{INCREMENTAL}-- pqflow: lookback=\"{value}\"\nSELECT 1"
        ));
        assert!(
            err.contains("model 'm'") && err.contains(value),
            "{value}: {err}"
        );
    }
    let err = dag_error("-- pqflow: lookback=\"3 days\"\nSELECT 1");
    assert!(
        err.contains("model 'm'") && err.contains("not materialized"),
        "{err}"
    );
}

/// (id, day of January 2026, amount)
type Row = (i64, u32, i64);
const WEEK: [Row; 7] = [
    (1, 1, 10),
    (2, 2, 20),
    (3, 3, 30),
    (4, 4, 40),
    (5, 5, 50),
    (6, 6, 60),
    (7, 7, 70),
];

/// One source row as a SQL tuple; `ts` is midnight of `day`.
fn event(id: i64, day: u32, amount: &str) -> String {
    format!("({id}, DATE '2026-01-{day:02}', '{amount}', TIMESTAMP '2026-01-{day:02} 00:00:00')")
}

async fn write_events(project: &TempProject, rows: &[Row]) {
    let values: Vec<String> = rows
        .iter()
        .map(|(id, day, amount)| event(*id, *day, &amount.to_string()))
        .collect();
    write_values(project, &values).await;
}

/// `rows` are SQL tuples of (id, day, amount as text, ts).
async fn write_values(project: &TempProject, rows: &[String]) {
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {}) AS t(id, day, amount, ts)) TO '{}' STORED AS PARQUET",
        rows.join(", "),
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

async fn project(header: &str, model: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n",
    );
    project.write("models/events_clean.sql", &format!("{header}{model}"));
    write_events(&project, &WEEK).await;
    project
}

async fn standard() -> TempProject {
    project(&format!("{INCREMENTAL}{LOOKBACK}"), MODEL).await
}

/// Run the pipeline and return the `events_clean` line.
async fn run(project: &TempProject, full_refresh: bool) -> anyhow::Result<String> {
    let (cfg, dag) = load_project(project.path())?;
    let options = RunOptions {
        full_refresh,
        ..RunOptions::default()
    };
    let stats = runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(stats[0].line(0))
}

/// Run only the named models (`--select`).
async fn run_selected(project: &TempProject, names: &[&str]) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(project.path())?;
    let selected: BTreeSet<String> = names.iter().map(|n| n.to_string()).collect();
    let options = RunOptions {
        selected: Some(&selected),
        ..RunOptions::default()
    };
    runner::run_with(project.path(), &cfg, &dag, &options).await?;
    Ok(())
}

/// Partition directory -> its file names.
fn snapshot(project: &TempProject) -> BTreeMap<String, Vec<String>> {
    let out = project.path().join("out/events_clean");
    std::fs::read_dir(out)
        .unwrap()
        .map(|e| e.unwrap().path())
        .map(|dir| {
            let mut files: Vec<String> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|f| f.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            files.sort();
            (
                dir.file_name().unwrap().to_string_lossy().into_owned(),
                files,
            )
        })
        .collect()
}

/// `(id, amount)` of every row in the output, sorted.
async fn output_rows(project: &TempProject) -> Vec<(i64, String)> {
    let out = project.path().join("out/events_clean/");
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(
            out.to_str().unwrap(),
            ParquetReadOptions::default().table_partition_cols(vec![(
                "day".to_string(),
                datafusion::arrow::datatypes::DataType::Utf8,
            )]),
        )
        .await
        .unwrap();
    ctx.register_table("t", df.into_view()).unwrap();
    let batches = ctx
        .sql("SELECT id, CAST(amount AS VARCHAR) AS text FROM t ORDER BY id, text")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let ids = b.column(0).as_primitive::<Int64Type>();
            let amounts = b.column(1).as_string_view();
            (0..b.num_rows())
                .map(|i| (ids.value(i), amounts.value(i).to_string()))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn rebuilds_on_first_run_and_full_refresh() {
    let project = standard().await;
    let line = run(&project, false).await.unwrap();
    assert!(
        line.contains("7 rows") && !line.contains("rewrote"),
        "{line}"
    );
    assert_eq!(snapshot(&project).len(), 7);

    let line = run(&project, true).await.unwrap();
    assert!(
        line.contains("7 rows") && !line.contains("rewrote"),
        "{line}"
    );
}

#[tokio::test]
async fn rewrites_only_the_changed_partition() {
    let project = standard().await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    let mut rows = WEEK.to_vec();
    rows[5].2 = 61; // day 6, inside the window (days 4..=7)
    write_events(&project, &rows).await;
    let line = run(&project, false).await.unwrap();

    assert!(line.contains("rewrote 1 of 7 partitions"), "{line}");
    let after = snapshot(&project);
    for (dir, files) in &before {
        if dir == "day=2026-01-06" {
            assert_ne!(&after[dir], files);
            assert_eq!(after[dir].len(), 1);
        } else {
            assert_eq!(&after[dir], files, "{dir} changed");
        }
    }
    let amounts: Vec<String> = output_rows(&project)
        .await
        .into_iter()
        .map(|r| r.1)
        .collect();
    assert_eq!(amounts, ["10", "20", "30", "40", "50", "61", "70"]);
}

#[tokio::test]
async fn a_partition_column_named_n_is_compared_and_rewritten() {
    let header = format!("{INCREMENTAL}{LOOKBACK}").replace("partition_by=day", "partition_by=n");
    let project = project(&header, "SELECT id, day AS n, amount, ts FROM events").await;
    run(&project, false).await.unwrap();

    let mut rows = WEEK.to_vec();
    rows[5].2 = 61;
    write_events(&project, &rows).await;
    let line = run(&project, false).await.unwrap();
    assert!(line.contains("rewrote 1 of 7 partitions"), "{line}");
}

#[tokio::test]
async fn leaves_an_unchanged_output_alone() {
    let project = standard().await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    let line = run(&project, false).await.unwrap();
    assert!(line.contains("rewrote 0 of 7 partitions"), "{line}");
    assert_eq!(snapshot(&project), before);
}

#[tokio::test]
async fn ignores_rows_older_than_the_window() {
    let project = standard().await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    let mut rows = WEEK.to_vec();
    rows.push((99, 2, 990)); // day 2 is before the window start (day 4)
    rows[0].2 = 11; // a changed old row is not picked up either
    write_events(&project, &rows).await;
    let line = run(&project, false).await.unwrap();

    assert!(line.contains("rewrote 0 of 7 partitions"), "{line}");
    assert_eq!(snapshot(&project), before);
    assert_eq!(output_rows(&project).await.len(), 7);
}

#[tokio::test]
async fn removes_a_window_partition_the_select_no_longer_produces() {
    let project = standard().await;
    run(&project, false).await.unwrap();

    let rows: Vec<Row> = WEEK.iter().copied().filter(|r| r.1 != 6).collect();
    write_events(&project, &rows).await;
    let line = run(&project, false).await.unwrap();

    assert!(line.contains("rewrote 1 of 6 partitions"), "{line}");
    assert!(!snapshot(&project).contains_key("day=2026-01-06"));
    let ids: Vec<i64> = output_rows(&project).await.iter().map(|r| r.0).collect();
    assert_eq!(ids, [1, 2, 3, 4, 5, 7]);
}

#[tokio::test]
async fn writes_new_partitions_and_late_rows() {
    let project = standard().await;
    run(&project, false).await.unwrap();

    // Day 8 is a new partition; id 9 is a late row in day 7.
    let mut rows = WEEK.to_vec();
    rows.extend([(8, 8, 80), (9, 7, 75)]);
    write_events(&project, &rows).await;
    let line = run(&project, false).await.unwrap();
    assert!(line.contains("rewrote 2 of 8 partitions"), "{line}");
    assert_eq!(output_rows(&project).await.len(), 9);

    let line = run(&project, false).await.unwrap();
    assert!(line.contains("rewrote 0 of 8 partitions"), "{line}");
    assert_eq!(output_rows(&project).await.len(), 9);
}

#[tokio::test]
async fn late_row_with_the_maximum_updated_at_lands_exactly_once() {
    let project = standard().await;
    run(&project, false).await.unwrap();

    let mut values: Vec<String> = WEEK
        .iter()
        .map(|(id, day, amount)| event(*id, *day, &amount.to_string()))
        .collect();
    // In-window day 6, but ts equals the output's current maximum (day 7).
    values.push("(8, DATE '2026-01-06', '80', TIMESTAMP '2026-01-07 00:00:00')".into());
    write_values(&project, &values).await;

    run(&project, false).await.unwrap();
    assert_eq!(output_rows(&project).await.len(), 8);
    run(&project, false).await.unwrap();
    assert_eq!(output_rows(&project).await.len(), 8);
}

#[tokio::test]
async fn rejects_a_null_partition_date() {
    let project = standard().await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    let mut values: Vec<String> = WEEK
        .iter()
        .map(|(id, day, amount)| event(*id, *day, &amount.to_string()))
        .collect();
    values.push("(8, CAST(NULL AS DATE), '80', TIMESTAMP '2026-01-07 00:00:00')".into());
    write_values(&project, &values).await;

    let err = format!("{:#}", run(&project, false).await.unwrap_err());
    assert!(
        err.contains("model 'events_clean'") && err.contains("NULL day"),
        "{err}"
    );
    assert_eq!(snapshot(&project), before);

    // The first run (and a full refresh) refuses it too.
    let err = format!("{:#}", run(&project, true).await.unwrap_err());
    assert!(
        err.contains("model 'events_clean'") && err.contains("NULL day"),
        "{err}"
    );
    assert_eq!(snapshot(&project), before);
}

#[tokio::test]
async fn rejects_unsupported_partitioning() {
    for (header, model, expected) in [
        (
            format!("{INCREMENTAL}-- pqflow: lookback=\"3 days\"\n"),
            MODEL,
            "model 'events_clean' sets lookback, which needs exactly one partition_by column, got 0",
        ),
        (
            format!("{INCREMENTAL}-- pqflow: partition_by=day,id\n-- pqflow: lookback=\"3 days\"\n"),
            MODEL,
            "model 'events_clean' sets lookback, which needs exactly one partition_by column, got 2",
        ),
        (
            format!("{INCREMENTAL}-- pqflow: partition_by=amount\n-- pqflow: lookback=\"3 days\"\n"),
            MODEL,
            "model 'events_clean' sets lookback, but partition column 'amount' is Utf8",
        ),
        (
            format!("{INCREMENTAL}-- pqflow: partition_by=ts\n-- pqflow: lookback=\"3 days\"\n"),
            MODEL,
            "model 'events_clean' sets lookback, but partition column 'ts' is Timestamp",
        ),
    ] {
        let project = project(&header, model).await;
        let err = run(&project, false).await.unwrap_err().to_string();
        assert!(err.contains(expected), "{header}: {err}");
    }
}

const CASTING: &str = "SELECT id, day, CAST(amount AS INT) AS amount, ts FROM events";

#[tokio::test]
async fn a_failing_select_leaves_the_output_alone() {
    let project = project(&format!("{INCREMENTAL}{LOOKBACK}"), CASTING).await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    // Day 5 would change fine; day 6 cannot be cast, so nothing is written.
    let values: Vec<String> = WEEK
        .iter()
        .map(|(id, day, amount)| {
            let amount = match *day {
                5 => "55".to_string(),
                6 => "oops".to_string(),
                _ => amount.to_string(),
            };
            event(*id, *day, &amount)
        })
        .collect();
    write_values(&project, &values).await;

    let err = format!("{:#}", run(&project, false).await.unwrap_err());
    assert!(err.contains("model 'events_clean'"), "{err}");
    assert_eq!(snapshot(&project), before);
}

#[cfg(unix)]
#[tokio::test]
async fn keeps_the_old_partition_when_replacing_it_fails() {
    use std::os::unix::fs::PermissionsExt;

    let project = standard().await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    let mut rows = WEEK.to_vec();
    rows[4].2 = 55; // day 5 is replaced first and stays replaced
    rows[5].2 = 61; // day 6 cannot be written into
    write_events(&project, &rows).await;
    let locked = project.path().join("out/events_clean/day=2026-01-06");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555)).unwrap();
    let result = run(&project, false).await;
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();

    let err = format!("{:#}", result.unwrap_err());
    assert!(
        err.contains("model 'events_clean'") && err.contains("day=2026-01-06"),
        "{err}"
    );
    let after = snapshot(&project);
    assert_eq!(after["day=2026-01-06"], before["day=2026-01-06"]);
    assert_ne!(after["day=2026-01-05"], before["day=2026-01-05"]);
    assert!(!project.path().join("out/.events_clean.staging").exists());
    let rows = output_rows(&project).await;
    assert!(rows.contains(&(6, "60".to_string())), "{rows:?}");
    assert!(rows.contains(&(5, "55".to_string())), "{rows:?}");
}

#[tokio::test]
async fn an_emptied_output_is_rebuilt_by_the_next_run() {
    let header =
        format!("{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: lookback=\"10 days\"\n");
    let project = project(&header, MODEL).await;
    run(&project, false).await.unwrap();

    // The window covers every partition and the SELECT now returns nothing.
    project.write(
        "models/events_clean.sql",
        &format!("{header}{MODEL} WHERE id < 0"),
    );
    let line = run(&project, false).await.unwrap();
    assert!(line.contains("rewrote 7 of 0 partitions"), "{line}");
    assert!(snapshot(&project).is_empty());

    project.write("models/events_clean.sql", &format!("{header}{MODEL}"));
    let line = run(&project, false).await.unwrap();
    assert!(
        line.contains("7 rows") && !line.contains("rewrote"),
        "{line}"
    );
    assert_eq!(output_rows(&project).await.len(), 7);
}

#[tokio::test]
async fn an_emptied_output_is_not_up_to_date() {
    let header =
        format!("{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: lookback=\"10 days\"\n");
    let project = project(&header, MODEL).await;
    run(&project, false).await.unwrap();
    project.write(
        "models/events_clean.sql",
        &format!("{header}{MODEL} WHERE id < 0"),
    );
    run(&project, false).await.unwrap();
    assert!(snapshot(&project).is_empty());

    // Nothing changed, but an output without files can't be read: the next run
    // makes it an empty table, and only then is the model skipped.
    let (cfg, dag) = load_project(project.path()).unwrap();
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    for built in [1, 0] {
        let stats = runner::run_with(project.path(), &cfg, &dag, &options)
            .await
            .unwrap();
        assert_eq!(stats.len(), built);
        assert_eq!(output_rows(&project).await.len(), 0);
    }
}

#[tokio::test]
async fn a_downstream_run_after_an_emptied_output_asks_for_the_upstream() {
    let header =
        format!("{INCREMENTAL}-- pqflow: partition_by=day\n-- pqflow: lookback=\"10 days\"\n");
    let project = project(&header, MODEL).await;
    project.write("models/downstream.sql", "SELECT id FROM events_clean");
    project.write(
        "models/ids.sql",
        "-- pqflow: materialized=view\nSELECT id FROM events_clean",
    );
    run(&project, false).await.unwrap();

    // The window covers every partition, so this run removes them all.
    project.write(
        "models/events_clean.sql",
        &format!("{header}{MODEL} WHERE id < 0"),
    );
    run_selected(&project, &["events_clean"]).await.unwrap();
    assert!(snapshot(&project).is_empty());

    let err = run_selected(&project, &["downstream"])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("model 'downstream' reads 'events_clean'")
            && err.contains("try --select +downstream"),
        "{err}"
    );
    assert!(!err.contains("planning"), "{err}");

    let err = run_selected(&project, &["ids"])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("model 'ids' reads 'events_clean'"), "{err}");
    assert!(!err.contains("planning"), "{err}");

    project.write("models/events_clean.sql", &format!("{header}{MODEL}"));
    run(&project, false).await.unwrap();
    run_selected(&project, &["downstream"]).await.unwrap();
    let ctx = SessionContext::new();
    let rows = ctx
        .read_parquet(
            project
                .path()
                .join("out/downstream.parquet")
                .to_str()
                .unwrap(),
            ParquetReadOptions::default(),
        )
        .await
        .unwrap()
        .count()
        .await
        .unwrap();
    assert_eq!(rows, 7);
}

#[tokio::test]
async fn a_reordered_select_does_not_rewrite_partitions() {
    let project = standard().await;
    run(&project, false).await.unwrap();
    let before = snapshot(&project);

    project.write(
        "models/events_clean.sql",
        &format!("{INCREMENTAL}{LOOKBACK}SELECT ts, amount, id, day FROM events"),
    );
    let line = run(&project, false).await.unwrap();
    assert!(line.contains("rewrote 0 of 7 partitions"), "{line}");
    assert_eq!(snapshot(&project), before);
}

/// The `events_clean` line after a first run over `before` and one over `after`.
async fn line_after(model: &str, before: &[&str], after: &[&str]) -> String {
    let project = project(&format!("{INCREMENTAL}{LOOKBACK}"), model).await;
    let rows = |rows: &[&str]| rows.iter().map(|r| r.to_string()).collect::<Vec<_>>();
    write_values(&project, &rows(before)).await;
    run(&project, false).await.unwrap();
    write_values(&project, &rows(after)).await;
    run(&project, false).await.unwrap()
}

const A: &str = "(1, DATE '2026-01-01', 'a', TIMESTAMP '2026-01-01 00:00:00')";
const B: &str = "(2, DATE '2026-01-01', 'b', TIMESTAMP '2026-01-01 00:00:00')";
const NO_AMOUNT: &str = "(1, DATE '2026-01-01', NULL, TIMESTAMP '2026-01-01 00:00:00')";
const EMPTY_AMOUNT: &str = "(1, DATE '2026-01-01', '', TIMESTAMP '2026-01-01 00:00:00')";
const DAY_2: &str = "(1, DATE '2026-01-02', 'a', TIMESTAMP '2026-01-01 00:00:00')";

#[tokio::test]
async fn counts_duplicate_rows_when_comparing() {
    for (before, after, changed) in [
        (vec![A, A, B], vec![B, A, A], 0),
        (vec![A, A, B], vec![A, B], 1),
        // As many rows, and the same distinct ones.
        (vec![A, A, B], vec![A, B, B], 1),
    ] {
        let line = line_after(MODEL, &before, &after).await;
        let expected = format!("rewrote {changed} of 1 partitions");
        assert!(line.contains(&expected), "{before:?} {after:?}: {line}");
    }
}

#[tokio::test]
async fn compares_nulls_as_values() {
    for (before, after, changed) in [
        (vec![NO_AMOUNT, B], vec![B, NO_AMOUNT], 0),
        (vec![NO_AMOUNT, B], vec![EMPTY_AMOUNT, B], 1),
        (vec![NO_AMOUNT, B], vec![A, B], 1),
    ] {
        let line = line_after(MODEL, &before, &after).await;
        let expected = format!("rewrote {changed} of 1 partitions");
        assert!(line.contains(&expected), "{before:?} {after:?}: {line}");
    }
}

#[tokio::test]
async fn a_row_that_moves_to_another_day_changes_both() {
    let line = line_after(MODEL, &[A, B, DAY_2], &[B, DAY_2, DAY_2]).await;
    assert!(line.contains("rewrote 2 of 2 partitions"), "{line}");
}

#[tokio::test]
async fn compares_nested_and_floating_point_columns() {
    let model = "SELECT id, day, ts, CAST(id AS DOUBLE) / 3 AS third, \
                 make_array(amount, 'x') AS list, \
                 named_struct('amount', amount, 'at', arrow_cast(ts, 'Timestamp(Second, None)')) AS s \
                 FROM events";
    let line = line_after(model, &[A, B], &[B, A]).await;
    assert!(line.contains("rewrote 0 of 1 partitions"), "{line}");
    let line = line_after(model, &[NO_AMOUNT, B], &[EMPTY_AMOUNT, B]).await;
    assert!(line.contains("rewrote 1 of 1 partitions"), "{line}");
}
