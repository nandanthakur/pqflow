use crate::common::TempProject;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::config::Config;
use pqflow::internals::dag::Dag;
use pqflow::internals::load_project;
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::settings::{parse_header, refresh_tiers, Every, Tier};
use std::collections::{BTreeMap, BTreeSet};

const INCREMENTAL: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const PARTITION: &str = "-- pqflow: partition_by=day\n";
const TIERS: &str =
    r#"[{ within = "2 days", every = "run" }, { within = "5 days", every = "7 days" }]"#;
const MODEL: &str = "SELECT id, day, amount, ts FROM events";

const DAY: i64 = 86_400;
const T0: i64 = 1_800_000_000;

/// Days of January 2026 in the source. With the newest day the 10th, days 8 to 10
/// are in the first tier (every run), 5 to 7 in the second (every 7 days) and
/// 1 to 4 are frozen.
const WEEKS: [u32; 10] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];

fn header() -> String {
    format!("{INCREMENTAL}{PARTITION}-- pqflow: refresh={TIERS}\n")
}

/// One source row as a SQL tuple: `id` is the day, `amount` the text given.
fn event(day: u32, amount: &str) -> String {
    format!("({day}, DATE '2026-01-{day:02}', '{amount}', TIMESTAMP '2026-01-{day:02} 00:00:00')")
}

/// A source with one row per day in `days`; the amount is `day * 10` unless
/// `changed` names the day, which gets `<day * 10>x`.
async fn write_events(project: &TempProject, days: &[u32], changed: &[u32]) {
    let values: Vec<String> = days
        .iter()
        .map(|d| {
            let amount = match changed.contains(d) {
                true => format!("{}x", d * 10),
                false => (d * 10).to_string(),
            };
            event(*d, &amount)
        })
        .collect();
    write_values(project, &values).await;
}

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
    write_events(&project, &WEEKS, &[]).await;
    project
}

async fn standard() -> TempProject {
    project(&header(), MODEL).await
}

fn at(now: i64) -> RunOptions<'static> {
    RunOptions {
        now: Some(now),
        ..RunOptions::default()
    }
}

async fn run(project: &TempProject, options: &RunOptions<'_>) -> anyhow::Result<Vec<ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, options).await
}

/// The run line of the one model.
async fn run_line(project: &TempProject, options: &RunOptions<'_>) -> String {
    run(project, options).await.unwrap()[0].line(0)
}

/// Partition directory name -> (file name -> bytes).
fn snapshot(project: &TempProject) -> BTreeMap<String, BTreeMap<String, Vec<u8>>> {
    let out = project.path().join("out/events_clean");
    std::fs::read_dir(out)
        .unwrap()
        .map(|e| e.unwrap().path())
        .map(|dir| {
            let files = std::fs::read_dir(&dir)
                .unwrap()
                .map(|f| f.unwrap().path())
                .map(|f| {
                    let name = f.file_name().unwrap().to_string_lossy().into_owned();
                    (name, std::fs::read(&f).unwrap())
                })
                .collect();
            (
                dir.file_name().unwrap().to_string_lossy().into_owned(),
                files,
            )
        })
        .collect()
}

fn partition(day: u32) -> String {
    format!("day=2026-01-{day:02}")
}

/// Date text -> unix seconds, from `.pqflow-state.toml`.
fn refreshed(project: &TempProject) -> BTreeMap<String, i64> {
    let text = std::fs::read_to_string(project.path().join("out/.pqflow-state.toml")).unwrap();
    let state: toml::Table = text.parse().unwrap();
    state["models"]["events_clean"]
        .get("refreshed")
        .and_then(toml::Value::as_table)
        .map(|t| {
            t.iter()
                .map(|(k, v)| (k.clone(), v.as_integer().unwrap()))
                .collect()
        })
        .unwrap_or_default()
}

fn time_of(project: &TempProject, day: u32) -> Option<i64> {
    refreshed(project)
        .get(&format!("2026-01-{day:02}"))
        .copied()
}

/// `(id, amount)` of every row in the output, read back through `query`'s
/// registration of the model, sorted.
async fn output_rows(project: &TempProject) -> Vec<(i64, String)> {
    let (cfg, dag) = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(project.path(), &cfg, &dag)
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT id, CAST(amount AS VARCHAR) FROM events_clean ORDER BY id")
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

async fn amount_of(project: &TempProject, day: u32) -> String {
    output_rows(project)
        .await
        .into_iter()
        .find(|(id, _)| *id == i64::from(day))
        .unwrap()
        .1
}

fn dag_error(sql: &str, config: &str) -> String {
    let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
    let cfg: Config = toml::from_str(&format!("[sources]\n{config}")).unwrap();
    let result = Dag::from_sql(models, &BTreeSet::new())
        .and_then(|dag| dag.with_settings(&cfg.models.settings));
    format!("{:#}", result.unwrap_err())
}

#[test]
fn the_toml_form_and_the_header_form_give_the_same_tiers() {
    let from_header = parse_header(&format!(
        "{INCREMENTAL}{PARTITION}-- pqflow: refresh={TIERS}\nSELECT 1"
    ))
    .unwrap();
    let cfg: Config = toml::from_str(&format!(
        "[sources]\n[models.m]\nmaterialized = \"incremental\"\npartition_by = [\"day\"]\n\
         refresh = {TIERS}\n"
    ))
    .unwrap();
    assert_eq!(from_header.refresh, cfg.models.settings["m"].refresh);

    let mut settings = from_header;
    settings.materialized = Some(pqflow::internals::config::Materialized::Incremental);
    settings.partition_by = Some(vec!["day".into()]);
    let expected = vec![
        Tier {
            within_days: 2,
            every: Every::Run,
        },
        Tier {
            within_days: 5,
            every: Every::Days(7),
        },
    ];
    assert_eq!(refresh_tiers("m", &settings).unwrap(), Some(expected));
}

#[test]
fn rejects_refresh_set_in_header_and_config() {
    let sql = format!("{}SELECT 1 AS ts", header());
    let err = dag_error(&sql, &format!("[models.m]\nrefresh = {TIERS}\n"));
    assert!(
        err.contains("sets refresh in both its header and [models.m]"),
        "{err}"
    );
    let err = dag_error(
        &format!("{INCREMENTAL}{PARTITION}-- pqflow: refresh={TIERS}\n-- pqflow: refresh={TIERS}\nSELECT 1"),
        "",
    );
    assert!(err.contains("refresh is set twice"), "{err}");
}

#[test]
fn rejects_invalid_tiers_naming_the_model() {
    let cases = [
        ("[]", "no tiers"),
        (r#"[{ within = "0 days", every = "run" }]"#, "0 days"),
        (r#"[{ within = "3 weeks", every = "run" }]"#, "3 weeks"),
        (
            r#"[{ within = "3 days", every = "run" }, { within = "2 days", every = "run" }]"#,
            "strictly ascending",
        ),
        (
            r#"[{ within = "3 days", every = "run" }, { within = "3 days", every = "run" }]"#,
            "strictly ascending",
        ),
        (r#"[{ within = "3 days", every = "0 days" }]"#, "0 days"),
        (r#"[{ within = "3 days", every = "weekly" }]"#, "weekly"),
    ];
    for (tiers, expected) in cases {
        let sql = format!("{INCREMENTAL}{PARTITION}-- pqflow: refresh={tiers}\nSELECT 1");
        let err = dag_error(&sql, "");
        assert!(
            err.contains("model 'm'") && err.contains(expected),
            "{tiers}: {err}"
        );
        // The same through pqflow.toml.
        let config = format!(
            "[models.m]\nmaterialized = \"incremental\"\nupdated_at = \"ts\"\n\
             partition_by = [\"day\"]\nrefresh = {tiers}\n"
        );
        let err = dag_error("SELECT 1", &config);
        assert!(
            err.contains("model 'm'") && err.contains(expected),
            "{tiers}: {err}"
        );
    }
}

#[test]
fn rejects_refresh_with_lookback_a_non_incremental_model_or_the_wrong_columns() {
    let tiers = format!("-- pqflow: refresh={TIERS}\n");
    let err = dag_error(
        &format!("{INCREMENTAL}{PARTITION}-- pqflow: lookback=\"3 days\"\n{tiers}SELECT 1"),
        "",
    );
    assert!(
        err.contains("model 'm'") && err.contains("both lookback and refresh"),
        "{err}"
    );

    let err = dag_error(&format!("{PARTITION}{tiers}SELECT 1"), "");
    assert!(
        err.contains("model 'm'") && err.contains("not materialized = incremental"),
        "{err}"
    );

    for partition in ["", "-- pqflow: partition_by=day,country\n"] {
        let err = dag_error(&format!("{INCREMENTAL}{partition}{tiers}SELECT 1"), "");
        assert!(
            err.contains("model 'm'") && err.contains("exactly one partition_by column"),
            "{partition}: {err}"
        );
    }
}

#[tokio::test]
async fn the_first_run_builds_everything_and_records_every_partition() {
    let project = standard().await;
    let line = run_line(&project, &at(T0)).await;
    assert!(
        line.contains("checked 10, rewrote 10, 0 unchanged"),
        "{line}"
    );
    assert_eq!(snapshot(&project).len(), 10);
    let times = refreshed(&project);
    assert_eq!(times.len(), 10);
    assert!(times.values().all(|t| *t == T0), "{times:?}");
}

#[tokio::test]
async fn a_due_partition_with_changed_rows_is_rewritten() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();

    write_events(&project, &WEEKS, &[9]).await;
    let line = run_line(&project, &at(T0 + 100)).await;
    // Days 8 to 10 are due on every run; only day 9 changed.
    assert!(line.contains("checked 3, rewrote 1, 2 unchanged"), "{line}");
    assert_eq!(amount_of(&project, 9).await, "90x");
    assert_eq!(time_of(&project, 9), Some(T0 + 100));
}

#[tokio::test]
async fn a_due_partition_with_unchanged_rows_keeps_its_files() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    let before = snapshot(&project);

    run(&project, &at(T0 + 100)).await.unwrap();
    assert_eq!(snapshot(&project), before);
    assert_eq!(time_of(&project, 10), Some(T0 + 100));
    // Not due: not read, and the time is as it was.
    assert_eq!(time_of(&project, 6), Some(T0));
}

#[tokio::test]
async fn a_partition_waits_for_its_tiers_interval() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    let before = snapshot(&project);

    // Day 6 is in the 7-day tier; its source rows change, but it was refreshed
    // 3 days ago.
    write_events(&project, &WEEKS, &[6]).await;
    let line = run_line(&project, &at(T0 + 3 * DAY)).await;
    assert!(line.contains("checked 3, rewrote 0, 3 unchanged"), "{line}");
    assert_eq!(snapshot(&project)[&partition(6)], before[&partition(6)]);
    assert_eq!(time_of(&project, 6), Some(T0));
    assert_eq!(amount_of(&project, 6).await, "60");

    let line = run_line(&project, &at(T0 + 7 * DAY)).await;
    assert!(line.contains("checked 6, rewrote 1, 5 unchanged"), "{line}");
    assert_eq!(amount_of(&project, 6).await, "60x");
    assert_eq!(time_of(&project, 6), Some(T0 + 7 * DAY));
    // The other partitions of the tier were checked and kept their files.
    assert_eq!(snapshot(&project)[&partition(5)], before[&partition(5)]);
    assert_eq!(time_of(&project, 5), Some(T0 + 7 * DAY));
}

#[tokio::test]
async fn frozen_partitions_are_left_alone_even_by_full_refresh() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    let before = snapshot(&project);

    write_events(&project, &WEEKS, &[1, 2]).await;
    run(&project, &at(T0 + 30 * DAY)).await.unwrap();
    for day in [1, 2, 3, 4] {
        assert_eq!(snapshot(&project)[&partition(day)], before[&partition(day)]);
        assert_eq!(time_of(&project, day), Some(T0));
    }

    let full = RunOptions {
        full_refresh: true,
        ..at(T0 + 31 * DAY)
    };
    run(&project, &full).await.unwrap();
    for day in [1, 2, 3, 4] {
        assert_eq!(snapshot(&project)[&partition(day)], before[&partition(day)]);
    }
    assert_eq!(amount_of(&project, 2).await, "20");
}

#[tokio::test]
async fn include_frozen_rewrites_only_the_frozen_partitions_that_changed() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    let before = snapshot(&project);

    write_events(&project, &WEEKS, &[2]).await;
    let options = RunOptions {
        include_frozen: true,
        ..at(T0 + DAY)
    };
    let line = run_line(&project, &options).await;
    // Days 8 to 10 and 1 to 4 are due; 5 to 7 are not.
    assert!(line.contains("checked 7, rewrote 1, 6 unchanged"), "{line}");
    assert_eq!(amount_of(&project, 2).await, "20x");
    assert_eq!(time_of(&project, 2), Some(T0 + DAY));
    for day in [1, 3, 4] {
        assert_eq!(snapshot(&project)[&partition(day)], before[&partition(day)]);
    }
}

#[tokio::test]
async fn new_days_are_written_but_not_ones_older_than_the_last_tier() {
    let project = project(&header(), MODEL).await;
    // The output lacks day 8 (inside the tiers) and day 1 (frozen).
    let without: Vec<u32> = WEEKS
        .iter()
        .copied()
        .filter(|d| *d != 8 && *d != 1)
        .collect();
    write_events(&project, &without, &[]).await;
    run(&project, &at(T0)).await.unwrap();
    assert!(!snapshot(&project).contains_key(&partition(8)));

    write_events(&project, &WEEKS, &[]).await;
    run(&project, &at(T0 + DAY)).await.unwrap();
    let out = snapshot(&project);
    assert!(out.contains_key(&partition(8)));
    assert!(!out.contains_key(&partition(1)));
    assert_eq!(time_of(&project, 8), Some(T0 + DAY));

    // A date newer than the newest partition.
    let mut more = WEEKS.to_vec();
    more.push(11);
    write_events(&project, &more, &[]).await;
    run(&project, &at(T0 + 2 * DAY)).await.unwrap();
    assert!(snapshot(&project).contains_key(&partition(11)));
    assert_eq!(time_of(&project, 11), Some(T0 + 2 * DAY));
}

#[tokio::test]
async fn full_refresh_refreshes_every_partition_that_is_not_frozen() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    let before = snapshot(&project);

    // Day 6 is not due a day later; day 2 is frozen and day 1 has left the SELECT.
    let rest: Vec<u32> = WEEKS.iter().copied().filter(|d| *d != 1).collect();
    write_events(&project, &rest, &[6, 2]).await;
    let options = RunOptions {
        full_refresh: true,
        ..at(T0 + DAY)
    };
    let line = run_line(&project, &options).await;
    assert!(line.contains("checked 6, rewrote 1, 5 unchanged"), "{line}");
    assert_eq!(amount_of(&project, 6).await, "60x");
    assert_eq!(amount_of(&project, 2).await, "20");
    let out = snapshot(&project);
    assert_eq!(out[&partition(1)], before[&partition(1)]);
    assert_eq!(out[&partition(2)], before[&partition(2)]);
}

#[tokio::test]
async fn a_refresh_model_is_never_skipped_and_full_keeps_frozen_partitions() {
    let project = standard().await;
    let skipping = RunOptions {
        skip_up_to_date: true,
        ..at(T0)
    };
    run(&project, &skipping).await.unwrap();
    let before = snapshot(&project);

    let stats = run(&project, &skipping).await.unwrap();
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].name, "events_clean");

    // `--full` forgets the refresh times, so the 7-day tier is due again.
    write_events(&project, &WEEKS, &[1, 6]).await;
    let full = RunOptions {
        reset_state: true,
        ..at(T0 + DAY)
    };
    run(&project, &full).await.unwrap();
    assert_eq!(amount_of(&project, 6).await, "60x");
    assert_eq!(snapshot(&project)[&partition(1)], before[&partition(1)]);
    assert_eq!(time_of(&project, 6), Some(T0 + DAY));
}

#[tokio::test]
async fn a_due_partition_the_select_no_longer_produces_is_removed() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();

    let rest: Vec<u32> = WEEKS.iter().copied().filter(|d| *d != 9).collect();
    write_events(&project, &rest, &[]).await;
    let line = run_line(&project, &at(T0 + DAY)).await;
    assert!(line.contains("checked 3, rewrote 1, 2 unchanged"), "{line}");
    assert!(!snapshot(&project).contains_key(&partition(9)));
    assert_eq!(time_of(&project, 9), None);
}

#[tokio::test]
async fn rows_for_partitions_that_are_not_due_are_ignored() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();

    // A new row on day 6 (second tier, not due) and one for frozen day 2.
    let mut rows: Vec<String> = WEEKS
        .iter()
        .map(|d| event(*d, &(d * 10).to_string()))
        .collect();
    rows.push(event(6, "extra"));
    rows.push(event(2, "extra"));
    write_values(&project, &rows).await;
    run(&project, &at(T0 + DAY)).await.unwrap();
    let rows = output_rows(&project).await;
    assert_eq!(rows.len(), 10, "{rows:?}");
}

#[tokio::test]
async fn rejects_a_null_date_or_a_partition_column_that_is_not_a_date() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    let mut rows: Vec<String> = WEEKS.iter().map(|d| event(*d, "x")).collect();
    rows.push("(99, CAST(NULL AS DATE), 'x', TIMESTAMP '2026-01-10 00:00:00')".to_string());
    write_values(&project, &rows).await;
    let err = run(&project, &at(T0 + DAY)).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("NULL day, but refresh needs a date"),
        "{err:#}"
    );

    let project = project_with_text_day().await;
    let err = run(&project, &at(T0)).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("sets refresh") && message.contains("not a date"),
        "{message}"
    );
}

async fn project_with_text_day() -> TempProject {
    project(
        &header(),
        "SELECT id, CAST(day AS VARCHAR) AS day, amount, ts FROM events",
    )
    .await
}

#[tokio::test]
async fn a_failed_model_loses_its_refresh_times() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();
    assert!(!refreshed(&project).is_empty());

    project.write(
        "models/events_clean.sql",
        &format!("{}SELECT id, day, amount, ts, nope FROM events", header()),
    );
    assert!(run(&project, &at(T0 + DAY)).await.is_err());
    let text = std::fs::read_to_string(project.path().join("out/.pqflow-state.toml")).unwrap();
    assert!(!text.contains("[models.events_clean"), "{text}");
}

#[tokio::test]
async fn the_catalog_lists_the_tiers() {
    let project = standard().await;
    let (cfg, dag) = load_project(project.path()).unwrap();
    let json: serde_json::Value = serde_json::from_str(
        &to_json(&catalog(project.path(), &cfg, &dag).await.unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(
        json["models"][0]["settings"]["refresh"],
        serde_json::json!([
            { "within_days": 2, "every_days": null },
            { "within_days": 5, "every_days": 7 }
        ])
    );

    let plain = project_with_plain_model().await;
    let (cfg, dag) = load_project(plain.path()).unwrap();
    let json: serde_json::Value =
        serde_json::from_str(&to_json(&catalog(plain.path(), &cfg, &dag).await.unwrap()).unwrap())
            .unwrap();
    assert!(json["models"][0]["settings"]["refresh"].is_null());
}

async fn project_with_plain_model() -> TempProject {
    project("", MODEL).await
}

#[tokio::test]
async fn the_cli_takes_include_frozen_but_not_with_watch() {
    let project = standard().await;
    let pqflow = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .arg("-p")
            .arg(project.path())
            .args(args)
            .output()
            .unwrap()
    };
    let help = pqflow(&["run", "--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains("--include-frozen"));

    let out = pqflow(&["run", "--watch", "--include-frozen"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--include-frozen"));

    let out = pqflow(&["run", "--include-frozen"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn a_schema_change_does_not_suggest_full_refresh() {
    let project = standard().await;
    run(&project, &at(T0)).await.unwrap();

    project.write(
        "models/events_clean.sql",
        &format!(
            "{}SELECT id, day, CAST(amount AS INT) AS amount, ts FROM events",
            header()
        ),
    );
    for options in [
        at(T0 + DAY),
        RunOptions {
            full_refresh: true,
            ..at(T0 + DAY)
        },
    ] {
        let err = format!("{:#}", run(&project, &options).await.unwrap_err());
        assert!(
            err.contains("model 'events_clean'") && err.contains("changed type"),
            "{err}"
        );
        assert!(!err.contains("--full-refresh"), "{err}");
        assert!(
            err.contains("delete") && err.contains("out/events_clean"),
            "{err}"
        );
    }
}

const DAILY: &str = "SELECT day, COUNT(*) AS n FROM events_clean GROUP BY day";

fn skipping(now: i64) -> RunOptions<'static> {
    RunOptions {
        skip_up_to_date: true,
        ..at(now)
    }
}

async fn with_daily(header: &str) -> TempProject {
    let project = standard().await;
    project.write("models/daily.sql", &format!("{header}{DAILY}"));
    project
}

fn names(stats: &[ModelStats]) -> Vec<&str> {
    stats.iter().map(|s| s.name.as_str()).collect()
}

fn event_counts(stats: &[ModelStats]) -> (u64, u64) {
    stats
        .iter()
        .find(|s| s.name == "events_clean")
        .unwrap()
        .refresh
        .unwrap()
}

#[tokio::test]
async fn a_first_build_builds_the_downstream_table() {
    let project = with_daily("").await;
    let stats = run(&project, &skipping(T0)).await.unwrap();
    assert_eq!(names(&stats), ["events_clean", "daily"]);
}

#[tokio::test]
async fn an_unchanged_refresh_skips_the_downstream_table() {
    let project = with_daily("").await;
    run(&project, &skipping(T0)).await.unwrap();
    let stats = run(&project, &skipping(T0)).await.unwrap();
    let (checked, rewrote) = event_counts(&stats);
    assert!(checked > 0);
    assert_eq!(rewrote, 0);
    assert_eq!(names(&stats), ["events_clean"]);
}

#[tokio::test]
async fn a_changed_due_partition_rebuilds_the_downstream_table() {
    let project = with_daily("").await;
    run(&project, &skipping(T0)).await.unwrap();
    write_events(&project, &WEEKS, &[9]).await;
    let stats = run(&project, &skipping(T0)).await.unwrap();
    assert_eq!(event_counts(&stats).1, 1);
    assert_eq!(names(&stats), ["events_clean", "daily"]);
}

#[tokio::test]
async fn full_rebuilds_the_downstream_table() {
    let project = with_daily("").await;
    run(&project, &skipping(T0)).await.unwrap();
    assert_eq!(
        names(&run(&project, &skipping(T0)).await.unwrap()),
        ["events_clean"]
    );
    let full = RunOptions {
        reset_state: true,
        skip_up_to_date: false,
        ..at(T0)
    };
    let stats = run(&project, &full).await.unwrap();
    assert!(names(&stats).contains(&"daily"));
}

#[tokio::test]
async fn a_changed_frozen_partition_rebuilds_the_downstream_table() {
    let project = with_daily("").await;
    run(&project, &skipping(T0)).await.unwrap();
    write_events(&project, &WEEKS, &[1]).await;
    let options = RunOptions {
        include_frozen: true,
        ..skipping(T0)
    };
    let stats = run(&project, &options).await.unwrap();
    assert_eq!(event_counts(&stats).1, 1);
    assert_eq!(names(&stats), ["events_clean", "daily"]);
}

#[tokio::test]
async fn full_refresh_with_nothing_changed_skips_the_downstream_table() {
    let project = with_daily("").await;
    run(&project, &skipping(T0)).await.unwrap();
    let options = RunOptions {
        full_refresh: true,
        ..skipping(T0)
    };
    let stats = run(&project, &options).await.unwrap();
    assert_eq!(event_counts(&stats).1, 0);
    assert_eq!(names(&stats), ["events_clean"]);
}

#[tokio::test]
async fn a_skipped_downstream_table_takes_no_snapshot() {
    let project = with_daily("-- pqflow: keep_snapshots=2\n").await;
    run(&project, &skipping(T0)).await.unwrap();
    write_events(&project, &WEEKS, &[9]).await;
    run(&project, &skipping(T0)).await.unwrap();
    let list = || {
        let mut found: Vec<_> = std::fs::read_dir(project.path().join("out/.snapshots/daily"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        found.sort();
        found
    };
    let before = list();
    assert_eq!(before.len(), 1);
    let stats = run(&project, &skipping(T0)).await.unwrap();
    assert_eq!(names(&stats), ["events_clean"]);
    assert_eq!(list(), before);
}

#[tokio::test]
async fn the_cli_prints_the_skip_line_for_the_downstream_table() {
    let project = with_daily("").await;
    let stdout = || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .arg("-p")
            .arg(project.path())
            .arg("run")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    stdout();
    let second = stdout();
    let collapsed = second.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(collapsed.contains("- daily up to date"), "{second}");
}
