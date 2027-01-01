use crate::common::{write_events, Row, TempProject};
use datafusion::prelude::SessionContext;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, metrics, Work};
use std::path::Path;
use std::process::{Command, Output};

const ROWS: [Row; 4] = [(1, 1, "SE"), (2, 1, "SE"), (3, 2, "SE"), (4, 2, "DK")];

fn config(extra: &str) -> String {
    format!("output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n{extra}")
}

const COUNT: &str = "[metrics.events_total]\ntable = \"events\"\nexpression = \"COUNT(*)\"\ndimensions = [\"country\", \"ts\"]\n";

async fn project(toml: &str) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", &config(toml));
    write_events(&project, &ROWS).await;
    project
}

fn load_error(project: &TempProject) -> String {
    format!("{:#}", load_project(project.path()).unwrap_err())
}

fn cli(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// Rows of the metric's SQL as text columns, through the path `pqflow metric` takes.
async fn metric_rows(project: &TempProject, name: &str, by: &[&str]) -> Vec<Vec<String>> {
    let loaded = load_project(project.path()).unwrap();
    let by: Vec<String> = by.iter().map(|s| s.to_string()).collect();
    let sql = metrics::sql(loaded.config(), name, &by).unwrap();
    let ctx = runner::context_with_models(&Work::on(&loaded))
        .await
        .unwrap();
    rows_as_text(&ctx, &sql).await
}

async fn rows_as_text(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for b in &batches {
        for r in 0..b.num_rows() {
            out.push(
                b.columns()
                    .iter()
                    .map(|c| datafusion::arrow::util::display::array_value_to_string(c, r).unwrap())
                    .collect(),
            );
        }
    }
    out
}

fn listing(dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, base: &Path, out: &mut Vec<String>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            out.push(p.strip_prefix(base).unwrap().display().to_string());
            if p.is_dir() {
                walk(&p, base, out);
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

#[tokio::test]
async fn metric_over_a_source_is_one_row() {
    let project = project(COUNT).await;
    assert_eq!(
        metric_rows(&project, "events_total", &[]).await,
        vec![vec!["4".to_string()]]
    );
}

#[tokio::test]
async fn by_groups_and_names_columns() {
    let project = project(COUNT).await;
    assert_eq!(
        metric_rows(&project, "events_total", &["country"]).await,
        vec![vec!["DK", "1"], vec!["SE", "3"]]
    );
    let loaded = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(&Work::on(&loaded))
        .await
        .unwrap();
    let sql = metrics::sql(loaded.config(), "events_total", &["country".to_string()]).unwrap();
    let schema = ctx.sql(&sql).await.unwrap().schema().clone();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["country", "events_total"]);
}

#[tokio::test]
async fn two_by_options_group_by_both() {
    let project = project(COUNT).await;
    let rows = metric_rows(&project, "events_total", &["country", "ts"]).await;
    assert_eq!(
        rows,
        vec![
            vec!["DK", "2026-01-02T00:00:00", "1"],
            vec!["SE", "2026-01-01T00:00:00", "2"],
            vec!["SE", "2026-01-02T00:00:00", "1"],
        ]
    );
}

#[tokio::test]
async fn metric_over_a_built_model_matches_a_hand_written_query() {
    let project = project(
        "[metrics.per_country]\ntable = \"by_country\"\nexpression = \"SUM(n)\"\ndimensions = [\"country\"]\n",
    )
    .await;
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM events GROUP BY country",
    );
    let loaded = load_project(project.path()).unwrap();
    let work = Work::on(&loaded);
    runner::run_with(&work, &RunOptions::default())
        .await
        .unwrap();
    let ctx = runner::context_with_models(&work).await.unwrap();
    let expected = rows_as_text(
        &ctx,
        "SELECT country, SUM(n) FROM by_country GROUP BY country ORDER BY country",
    )
    .await;
    assert_eq!(
        metric_rows(&project, "per_country", &["country"]).await,
        expected
    );
    assert_eq!(expected, vec![vec!["DK", "1"], vec!["SE", "3"]]);
}

#[tokio::test]
async fn unknown_metric_names_it_and_lists_known_ones() {
    let project = project(COUNT).await;
    let out = cli(&project, &["metric", "nope"]);
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("nope") && err.contains("events_total"),
        "{err}"
    );
}

#[test]
fn disallowed_dimension_fails_before_any_query() {
    let project = TempProject::new();
    project.write("pqflow.toml", &config(COUNT));
    let out = cli(&project, &["metric", "events_total", "--by", "secret"]);
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("secret") && err.contains("allowed dimensions: country, ts"),
        "{err}"
    );
}

#[tokio::test]
async fn metric_without_dimensions_says_none_are_allowed() {
    let project = project("[metrics.n]\ntable = \"events\"\nexpression = \"COUNT(*)\"\n").await;
    let out = cli(&project, &["metric", "n", "--by", "country"]);
    assert!(!out.status.success());
    assert!(stderr(&out).contains("allowed dimensions: none"));
}

#[tokio::test]
async fn repeated_by_fails() {
    let project = project(COUNT).await;
    let out = cli(
        &project,
        &[
            "metric",
            "events_total",
            "--by",
            "country",
            "--by",
            "country",
        ],
    );
    assert!(!out.status.success());
    assert!(stderr(&out).contains("country"));
}

#[tokio::test]
async fn cli_prints_the_result() {
    let project = project(COUNT).await;
    let out = cli(&project, &["metric", "events_total", "--by", "country"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("events_total") && text.contains("SE"),
        "{text}"
    );
}

#[tokio::test]
async fn missing_table_fails_at_load() {
    let project = project("[metrics.m]\nexpression = \"COUNT(*)\"\n").await;
    assert!(load_error(&project).contains("metric 'm'"));
}

#[tokio::test]
async fn blank_table_fails_at_load() {
    let project = project("[metrics.m]\ntable = \" \"\nexpression = \"COUNT(*)\"\n").await;
    assert!(load_error(&project).contains("metric 'm' has no table"));
}

#[tokio::test]
async fn missing_expression_fails_at_load() {
    let project = project("[metrics.m]\ntable = \"events\"\n").await;
    assert!(load_error(&project).contains("metric 'm'"));
}

#[tokio::test]
async fn unknown_table_fails_at_load() {
    let project = project("[metrics.m]\ntable = \"ghost\"\nexpression = \"COUNT(*)\"\n").await;
    let err = load_error(&project);
    assert!(err.contains("metric 'm'") && err.contains("ghost"), "{err}");
}

#[tokio::test]
async fn bad_metric_name_fails_at_load() {
    let project =
        project("[metrics.\"bad name\"]\ntable = \"events\"\nexpression = \"COUNT(*)\"\n").await;
    assert!(load_error(&project).contains("bad name"));
}

#[tokio::test]
async fn repeated_dimension_fails_at_load() {
    let project = project(
        "[metrics.m]\ntable = \"events\"\nexpression = \"COUNT(*)\"\ndimensions = [\"country\", \"country\"]\n",
    )
    .await;
    assert!(load_error(&project).contains("metric 'm'"));
}

#[tokio::test]
async fn empty_dimension_fails_at_load() {
    let project = project(
        "[metrics.m]\ntable = \"events\"\nexpression = \"COUNT(*)\"\ndimensions = [\"  \"]\n",
    )
    .await;
    assert!(load_error(&project).contains("metric 'm'"));
}

#[tokio::test]
async fn unknown_key_fails_at_load() {
    let project = project(
        "[metrics.m]\ntable = \"events\"\nexpression = \"COUNT(*)\"\ndimension = [\"country\"]\n",
    )
    .await;
    assert!(load_error(&project).contains("dimension"));
}

#[tokio::test]
async fn quoted_dimension_is_escaped_and_runs() {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &config(
            "[metrics.n]\ntable = \"events\"\nexpression = \"COUNT(*)\"\ndimensions = [\"sales \\\"region\\\"\"]\n",
        ),
    );
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let sql = format!(
        "COPY (SELECT * FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b')) AS t(id, \"sales \"\"region\"\"\")) TO '{}' STORED AS PARQUET",
        path.display()
    );
    SessionContext::new()
        .sql(&sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let loaded = load_project(project.path()).unwrap();
    let by = ["sales \"region\"".to_string()];
    let sql = metrics::sql(loaded.config(), "n", &by).unwrap();
    assert!(sql.contains("\"sales \"\"region\"\"\""), "{sql}");
    assert_eq!(
        metric_rows(&project, "n", &["sales \"region\""]).await,
        vec![vec!["a", "2"], vec!["b", "1"]]
    );
}

#[tokio::test]
async fn metric_command_writes_no_files() {
    let project = project(COUNT).await;
    let before = listing(project.path());
    let out = cli(&project, &["metric", "events_total", "--by", "country"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(listing(project.path()), before);
}

#[test]
fn no_metrics_is_reported_by_lookup() {
    let project = TempProject::new();
    project.write("pqflow.toml", &config(""));
    let loaded = load_project(project.path()).unwrap();
    let err = format!("{:#}", metrics::lookup(loaded.config(), "x").unwrap_err());
    assert!(
        err.contains("no metrics are defined in pqflow.toml"),
        "{err}"
    );
}

/// DataFusion registers `Top` as `top`, and `Events` as `events`.
#[tokio::test]
async fn a_metric_reads_a_name_with_a_capital_letter() {
    let toml = "Events = \"data/events.parquet\"\n\
                [metrics.of_model]\ntable = \"Top\"\nexpression = \"SUM(n)\"\n\
                [metrics.of_source]\ntable = \"Events\"\nexpression = \"COUNT(*)\"\n";
    for materialized in ["table", "view"] {
        let project = TempProject::new();
        project.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\n{toml}"),
        );
        write_events(&project, &ROWS).await;
        project.write(
            "models/Top.sql",
            &format!("-- pqflow: materialized={materialized}\nSELECT 7 AS n"),
        );
        let loaded = load_project(project.path()).unwrap();
        let work = Work::on(&loaded);
        runner::run(&work, None).await.unwrap();
        for (name, value) in [("of_model", "7"), ("of_source", "4")] {
            let df = metrics::run(&work, name, &[]).await.unwrap();
            let batches = df.collect().await.unwrap();
            let column = batches[0].column(0);
            let text = datafusion::arrow::util::display::array_value_to_string(column, 0).unwrap();
            assert_eq!(text, value, "{name}, {materialized}");
        }
    }
}

#[tokio::test]
async fn a_metric_does_not_read_another_table_of_the_same_registered_name() {
    let project = project("[metrics.n]\ntable = \"Events\"\nexpression = \"COUNT(*)\"\n").await;
    project.write("models/Events.sql", "SELECT 1 AS n");
    let loaded = load_project(project.path()).unwrap();
    let err = metrics::run(&Work::on(&loaded), "n", &[])
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "'Events' and 'events' are the same table name in SQL; rename one"
    );
}

/// Two orders of AT in the year before, visits of CH without an order, and the other way for FR.
const RATIO: &str = "output_dir = \"out\"\n\
    [sources]\norders = \"orders.csv\"\nvisits = \"visits.csv\"\n\
    [metrics.orders]\ntable = \"orders\"\nexpression = \"COUNT(*)\"\n\
    dimensions = [\"country\", \"year\", \"product\"]\n\
    [metrics.visits]\ntable = \"visits\"\nexpression = \"SUM(visits)\"\n\
    dimensions = [\"year\", \"country\", \"page\"]\n\
    [metrics.orders_per_visit]\nnumerator = \"orders\"\ndenominator = \"visits\"\n";

fn ratio_project(extra: &str) -> TempProject {
    let p = TempProject::new();
    p.write("pqflow.toml", &format!("{RATIO}{extra}"));
    p.write(
        "orders.csv",
        "country,year,product\nAT,2026,a\nDE,2026,a\nDE,2026,b\nFR,2026,a\n,2026,a\n",
    );
    p.write(
        "visits.csv",
        "country,year,page,visits\nAT,2026,x,1\nAT,2026,y,3\nDE,2026,x,8\nCH,2026,x,5\n,2026,x,2\n",
    );
    p
}

#[tokio::test]
async fn a_ratio_groups_each_table_by_itself() {
    let p = ratio_project("");
    let all = metric_rows(&p, "orders_per_visit", &[]).await;
    assert_eq!(all, [[(5.0 / 19.0).to_string()]]);
    let groups = [
        ["AT", "0.25"],
        ["CH", ""],
        ["DE", "0.25"],
        ["FR", ""],
        ["", "0.5"],
    ];
    let by_country = metric_rows(&p, "orders_per_visit", &["country"]).await;
    assert_eq!(by_country, groups);
    let by_both = metric_rows(&p, "orders_per_visit", &["country", "year"]).await;
    let groups = groups.map(|[country, ratio]| [country, "2026", ratio]);
    assert_eq!(by_both, groups);
}

#[tokio::test]
async fn a_ratio_of_nothing_is_null() {
    let p = ratio_project("");
    p.write("visits.csv", "country,year,page,visits\nAT,2026,x,0\n");
    let rows = metric_rows(&p, "orders_per_visit", &[]).await;
    assert_eq!(rows, [[""]]);
}

#[test]
fn the_command_line_and_the_catalog_know_a_ratio() {
    let p = ratio_project("");
    let out = cli(&p, &["metric", "orders_per_visit", "--by", "country"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("| DE      | 0.25"), "{text}");

    let out = cli(&p, &["metric", "orders_per_visit", "--by", "product"]);
    let e = stderr(&out);
    let why = "cannot be grouped by 'product', as metric 'visits' has no such dimension; \
               allowed dimensions: country, year";
    assert!(e.contains(why), "{e}");

    let out = cli(&p, &["catalog"]);
    let catalog: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let ratio = &catalog["metrics"][1];
    assert_eq!(ratio["numerator"], "orders", "{ratio}");
    assert_eq!(ratio["dimensions"], serde_json::json!(["country", "year"]));
    assert!(ratio.get("table").is_none(), "{ratio}");
}

#[test]
fn a_ratio_that_cannot_work_fails_at_load() {
    for (metric, problem) in [
        ("numerator = \"orders\"", "needs both"),
        (
            "numerator = \"orders\"\ndenominator = \"x\"",
            "uses metric 'x', which is not in [metrics]",
        ),
        (
            "numerator = \"orders\"\ndenominator = \"orders_per_visit\"",
            "which is a ratio itself",
        ),
        (
            "numerator = \"orders\"\ndenominator = \"visits\"\ntable = \"orders\"",
            "can't set table",
        ),
        (
            "numerator = \"orders\"\ndenominator = \"visits\"\ndimensions = [\"year\"]",
            "can't set table, expression or dimensions",
        ),
    ] {
        let p = ratio_project(&format!("[metrics.m]\n{metric}\n"));
        let e = load_error(&p);
        assert!(e.contains("metric 'm'") && e.contains(problem), "{e}");
    }
}
