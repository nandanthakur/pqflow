use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, unit_tests, vars, Work};
use serde_json::Value;

const ON: &str = "exact_decimals = true\n";

/// A project without sources: the models write their own rows.
fn project(setting: &str, models: &[(&str, &str)]) -> TempProject {
    let project = TempProject::new();
    configure(&project, setting, "");
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    project
}

fn configure(project: &TempProject, setting: &str, tables: &str) {
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n{setting}[sources]\n[vars]\nrate = 1.19\n{tables}"),
    );
}

/// The first row of `SELECT <values> FROM one`, as text. `one` has the DECIMAL `d`, the DOUBLE `v`
/// and the whole number `n`.
async fn row(project: &TempProject, values: &[&str]) -> anyhow::Result<Vec<String>> {
    let loaded = load_project(project.path())?;
    let ctx = runner::context_with_models(&Work::on(&loaded)).await?;
    let values = values.iter().enumerate();
    let columns: Vec<String> = values.map(|(i, v)| format!("{v} AS c{i}")).collect();
    let sql = format!(
        "WITH one AS (SELECT CAST(2.50 AS DECIMAL(10, 2)) AS d, CAST(3 AS DOUBLE) AS v, \
         CAST(3 AS BIGINT) AS n) SELECT {} FROM one",
        columns.join(", ")
    );
    let batches = vars::plan_query(&ctx, &sql, loaded.vars())
        .await?
        .collect()
        .await?;
    let batch = batches.iter().find(|batch| batch.num_rows() > 0).unwrap();
    let columns = batch.columns().iter();
    Ok(columns
        .map(|column| array_value_to_string(column, 0))
        .collect::<Result<_, _>>()?)
}

/// The tables a run built.
async fn built(project: &TempProject) -> anyhow::Result<Vec<String>> {
    let loaded = load_project(project.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(&Work::on(&loaded), &options).await?;
    let tables = stats.into_iter().filter(|model| !model.view);
    Ok(tables.map(|model| model.name).collect())
}

#[tokio::test]
async fn a_decimal_times_a_written_number_is_exact() {
    let (off, on) = (project("", &[]), project(ON, &[]));
    for (calculation, before, exact) in [
        ("d * 1.19", "2.9749999999999996", "2.9750"),
        ("1.19 * d", "2.9749999999999996", "2.9750"),
        ("d * -1.19", "-2.9749999999999996", "-2.9750"),
        ("d * (1 + 0.19)", "2.9749999999999996", "2.9750"),
        ("d * n * 1.19", "8.924999999999999", "8.9250"),
        ("n * 1.19 * d", "8.924999999999999", "8.9250"),
        ("sum(d) OVER () * 1.19", "2.9749999999999996", "2.9750"),
        (
            "d * CASE n WHEN 3 THEN 1.19 ELSE 1.07 END",
            "2.9749999999999996",
            "2.9750",
        ),
        ("d % 0.7", "0.40000000000000013", "0.40"),
        ("d + 0.005", "2.505", "2.505"),
        ("d / 1.19", "2.100840336134454", "2.100840"),
    ] {
        let of = async |project| row(project, &[calculation]).await.unwrap()[0].clone();
        assert_eq!(of(&off).await, before, "{calculation} without the setting");
        assert_eq!(of(&on).await, exact, "{calculation}");
    }
}

/// The amounts of the issue: every cent from 0.01 to 1,000.00.
#[tokio::test]
async fn no_amount_gets_another_cent() {
    let wrong = |rate: &str, thousandths: u32| {
        format!(
            "(SELECT count(*) FROM (SELECT value AS cents, \
             CAST(CAST(value AS DECIMAL(10, 2)) / 100 AS DECIMAL(10, 2)) AS amount \
             FROM generate_series(1, 100000)) \
             WHERE CAST(round(amount * {rate}, 2) AS DECIMAL(12, 2)) * 100 \
             <> (cents * {thousandths} + 500) / 1000)"
        )
    };
    let counts = [wrong("1.19", 1190), wrong("1.075", 1075)];
    let counts = [counts[0].as_str(), counts[1].as_str()];
    let off = row(&project("", &[]), &counts).await.unwrap();
    let on = row(&project(ON, &[]), &counts).await.unwrap();
    assert!(off.iter().all(|count| count != "0"), "{off:?}");
    assert_eq!(on, ["0", "0"]);
}

/// What DataFusion's own setting changes too, and why this isn't that one.
#[tokio::test]
async fn a_number_beside_anything_else_stays_a_double() {
    let (off, on) = (project("", &[]), project(ON, &[]));
    let values = [
        "1.0 * 2 / 3",
        "1 / 3.0 * 3",
        "0.1 + 0.2",
        "n * 1.19",
        "1e300",
        "v * 0.1",
        "v / 0.3",
        "sum(v * 0.1) OVER ()",
        "coalesce(v, 0.0)",
        "greatest(v, 0.0)",
        "CASE WHEN v > 1.5 THEN v ELSE 0.0 END",
        "arrow_typeof(coalesce(v, 0.0))",
        "arrow_typeof(1.19)",
        "arrow_typeof(n * 1.19)",
        "CAST('NaN' AS DOUBLE) > 1.5",
        "CAST('1e20' AS DOUBLE) BETWEEN 1.5 AND 3.5",
        "CAST('inf' AS DOUBLE) IN (1.5, 2.5)",
        "nullif(CAST('1e20' AS DOUBLE), 0.0)",
        "d > 1.19",
        "d = 2.5",
        // The ways to keep a DOUBLE.
        "d * CAST(1.19 AS DOUBLE)",
        "CAST(d AS DOUBLE) * 1.19",
        "d * v",
        // As a DECIMAL, 1 / 3.0 is 0.3333, and 1e300 has too many digits.
        "d * (1 / 3.0)",
        "d * 1e300",
    ];
    let before = row(&off, &values).await.unwrap();
    assert_eq!(row(&on, &values).await.unwrap(), before);
}

#[tokio::test]
async fn a_variable_stays_a_double_unless_it_is_cast() {
    let on = project(ON, &[]);
    let both = ["d * $rate", "d * CAST($rate AS DECIMAL(4, 2))"];
    let values = row(&on, &both).await.unwrap();
    assert_eq!(values, ["2.9749999999999996", "2.9750"]);
}

#[tokio::test]
async fn a_result_with_too_many_digits_fails() {
    let on = project(ON, &[]);
    // 38 digits, 22 of them after the point.
    let of = |amount: &str| format!("CAST('{amount}' AS DECIMAL(38, 20)) * 1.19");
    let fits = row(&on, &[&of("8000000000000000")]).await.unwrap();
    assert_eq!(fits, ["9520000000000000.0000000000000000000000"]);
    for (calculation, expected) in [
        (of("20000000000000000"), "Overflow"),
        (
            "CAST(5000 AS DECIMAL(38, 20)) * 0.3333333333333333".to_string(),
            "Overflow",
        ),
        (
            "CAST(5 AS DECIMAL(38, 20)) * 0.0003333333333333333".to_string(),
            "would exceed max scale",
        ),
        ("d / 0.0".to_string(), "Divide by zero"),
    ] {
        let e = format!("{:#}", row(&on, &[&calculation]).await.unwrap_err());
        assert!(e.contains(expected), "{calculation}: {e}");
    }
}

const GROSS: &str = "SELECT CAST(2.50 AS DECIMAL(10, 2)) * 1.19 AS gross";

#[tokio::test]
async fn turning_it_on_or_off_builds_the_tables_once() {
    let view = format!("-- pqflow: materialized=view\n{GROSS}");
    let models = [
        ("bill", GROSS),
        ("rates", view.as_str()),
        ("report", "SELECT gross FROM rates"),
    ];
    let p = project("", &models);
    let both = ["bill", "report"];
    assert_eq!(built(&p).await.unwrap(), both);
    let gross = ["(SELECT gross FROM bill)", "(SELECT gross FROM report)"];
    let inexact = ["2.9749999999999996", "2.9749999999999996"];
    assert_eq!(row(&p, &gross).await.unwrap(), inexact);

    configure(&p, ON, "");
    assert_eq!(built(&p).await.unwrap(), both);
    assert_eq!(row(&p, &gross).await.unwrap(), ["2.9750", "2.9750"]);
    assert!(built(&p).await.unwrap().is_empty());

    configure(&p, "exact_decimals = false\n", "");
    assert_eq!(built(&p).await.unwrap(), both);
    assert_eq!(row(&p, &gross).await.unwrap(), inexact);
    configure(&p, "", "");
    assert!(built(&p).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_incremental_model_asks_for_a_full_refresh() {
    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
    let model = format!("{header}{GROSS}, TIMESTAMP '2026-01-01' AS ts");
    let p = project("", &[("bill", &model)]);
    built(&p).await.unwrap();

    configure(&p, ON, "");
    let e = format!("{:#}", built(&p).await.unwrap_err());
    assert!(e.contains("'gross' changed type from Float64"), "{e}");
    assert!(e.contains("--full-refresh"), "{e}");
}

/// Both plan the models in a session of their own.
#[tokio::test]
async fn unit_tests_and_the_catalog_calculate_as_a_run_does() {
    let p = project(ON, &[("bill", GROSS)]);
    let test = "[unit_tests.exact]\nmodel = \"bill\"\nexpect = [{ gross = \"2.9750\" }]\n";
    configure(&p, ON, test);
    let loaded = load_project(p.path()).unwrap();
    let outcomes = unit_tests::run(&loaded).await.unwrap();
    assert_eq!(outcomes[0].failure, None);

    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    let catalog: Value = serde_json::from_str(&json).unwrap();
    let gross = &catalog["models"][0]["columns"][0];
    assert_eq!(gross["type"], "Decimal128(14, 4)", "{gross}");
}
