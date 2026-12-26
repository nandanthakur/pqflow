use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, unit_tests};

const V1: &str = "id,amount,qty,updated_at\n1,10,1,2024-01-01\n";
const V2: &str = "id,qty,amount,updated_at\n2,5,20,2024-01-02\n";

fn project(source: &str, model: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nt = {{ path = \"data/t\", format = \"csv\"{source} }}\n"),
    );
    project.write("models/m.sql", model);
    project
}

fn write(project: &TempProject, rel: &str, text: &str) {
    let path = project.path().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

async fn run(project: &TempProject) -> anyhow::Result<()> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await?;
    Ok(())
}

/// A failed run's message, with its causes.
async fn run_error(project: &TempProject) -> String {
    format!("{:#}", run(project).await.unwrap_err())
}

/// The cells of `sql` over the output of model `m`, as text (NULL as "NULL").
async fn table(project: &TempProject, sql: &str) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let out = project.path().join("out/m.parquet");
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| match c.is_null(row) {
                        true => "NULL".to_string(),
                        false => array_value_to_string(c, row).unwrap(),
                    })
                    .collect(),
            );
        }
    }
    rows
}

/// The column names of the output of model `m`.
async fn columns(project: &TempProject) -> Vec<String> {
    let ctx = SessionContext::new();
    let out = project.path().join("out/m.parquet");
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let schema = ctx.table("m").await.unwrap().schema().clone();
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

fn strings(cells: &[&[&str]]) -> Vec<Vec<String>> {
    cells
        .iter()
        .map(|row| row.iter().map(|c| c.to_string()).collect())
        .collect()
}

#[tokio::test]
async fn matches_reordered_columns_by_name() {
    let p = project("", "SELECT id, amount, qty FROM t");
    write(&p, "data/t/v1.csv", V1);
    write(&p, "data/t/v2.csv", V2);
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY id").await,
        strings(&[&["1", "10", "1"], &["2", "20", "5"]]),
        "columns are matched by header name"
    );
}

#[tokio::test]
async fn a_file_that_adds_a_column_reads_null_elsewhere() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id,amount\n1,10\n");
    write(&p, "data/t/b.csv", "id,amount,note\n2,20,2024\n");
    run(&p).await.unwrap();
    assert_eq!(columns(&p).await, ["id", "amount", "note"]);
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY id").await,
        strings(&[&["1", "10", "NULL"], &["2", "20", "2024"]])
    );
}

#[tokio::test]
async fn a_file_that_lacks_a_column_reads_null() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id,amount,qty\n1,10,1\n");
    write(&p, "data/t/b.csv", "id,qty\n2,5\n");
    run(&p).await.unwrap();
    assert_eq!(columns(&p).await, ["id", "amount", "qty"]);
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY id").await,
        strings(&[&["1", "10", "1"], &["2", "NULL", "5"]])
    );
}

#[tokio::test]
async fn a_repeated_header_name_fails_naming_the_file() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id,amount\n1,10\n");
    write(&p, "data/t/dup.csv", "id,amount,id\n2,20,3\n");
    let err = run_error(&p).await;
    assert!(err.contains("registering source 't'"), "{err}");
    assert!(err.contains("dup.csv"), "{err}");
}

#[tokio::test]
async fn a_repeated_header_name_fails_in_a_file_that_agrees_with_the_rest() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id,id\n1,2\n");
    write(&p, "data/t/b.csv", "id,id\n3,4\n");
    let err = run_error(&p).await;
    assert!(err.contains("a.csv"), "{err}");
}

#[tokio::test]
async fn the_same_column_with_two_types_fails_naming_both_files() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id,amount\n1,10\n");
    write(&p, "data/t/b.csv", "amount,id\nten,2\n");
    let err = run_error(&p).await;
    for part in ["registering source 't'", "source 't'", "'amount'"] {
        assert!(err.contains(part), "{part}: {err}");
    }
    for part in ["Int64", "Utf8", "a.csv", "b.csv"] {
        assert!(err.contains(part), "{part}: {err}");
    }
}

#[tokio::test]
async fn a_column_without_values_takes_the_other_files_type() {
    for b in ["amount,id\n,2\n", "id,amount\n2,\n"] {
        for (first, second) in [("a", "b"), ("b", "a")] {
            let p = project("", "SELECT id, amount + 1 AS next FROM t");
            write(&p, &format!("data/t/{first}.csv"), "id,amount\n1,10\n");
            write(&p, &format!("data/t/{second}.csv"), b);
            run(&p).await.unwrap();
            assert_eq!(
                table(&p, "SELECT * FROM m ORDER BY id").await,
                strings(&[&["1", "11"], &["2", "NULL"]])
            );
        }
    }
}

#[tokio::test]
async fn a_file_with_only_a_header_takes_the_other_files_types() {
    let p = project("", "SELECT id, amount + 1 AS next FROM t");
    write(&p, "data/t/a.csv", "id,amount\n");
    write(&p, "data/t/b.csv", "id,amount\n1,10\n");
    run(&p).await.unwrap();
    assert_eq!(table(&p, "SELECT * FROM m").await, strings(&[&["1", "11"]]));
}

#[tokio::test]
async fn without_a_header_columns_stay_positional() {
    let p = project(", has_header = false", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "1,10\n");
    write(&p, "data/t/b.csv", "2,20\n");
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY 1").await,
        strings(&[&["1", "10"], &["2", "20"]])
    );
}

#[tokio::test]
async fn without_a_header_a_different_column_count_fails_naming_the_file() {
    let p = project(", has_header = false", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "1,10\n");
    write(&p, "data/t/b.csv", "2,20\n");
    write(&p, "data/t/c.csv", "3,30,x\n");
    let err = run_error(&p).await;
    assert!(err.contains("registering source 't'"), "{err}");
    assert!(err.contains("c.csv"), "{err}");
    assert!(!err.contains("b.csv"), "{err}");
}

#[tokio::test]
async fn column_order_is_first_file_then_new_columns_whatever_the_creation_order() {
    for reverse in [false, true] {
        let p = project("", "SELECT * FROM t");
        let mut files = [
            ("a.csv", "id,amount\n1,10\n"),
            ("b.csv", "qty,id,note\n5,2,n\n"),
            ("c.csv", "id,extra,note\n3,e,m\n"),
        ];
        if reverse {
            files.reverse();
        }
        for (name, text) in files {
            write(&p, &format!("data/t/{name}"), text);
        }
        run(&p).await.unwrap();
        assert_eq!(
            columns(&p).await,
            ["id", "amount", "qty", "note", "extra"],
            "reverse = {reverse}"
        );
    }
}

#[tokio::test]
async fn only_csv_files_are_read_and_delimiters_apply() {
    let p = project(", delimiter = \";\"", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id;amount\n1;10\n");
    write(&p, "data/t/b.csv", "amount;id\n20;2\n");
    write(&p, "data/t/notes.txt", "not,a,csv\n");
    write(&p, "data/t/empty.csv", "");
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY id").await,
        strings(&[&["1", "10"], &["2", "20"]])
    );
}

#[tokio::test]
async fn agreeing_files_and_a_single_file_read_as_before() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id,amount\n1,10\n");
    write(&p, "data/t/b.csv", "id,amount\n2,20\n");
    run(&p).await.unwrap();
    assert_eq!(table(&p, "SELECT * FROM m ORDER BY id").await.len(), 2);

    let p = project("", "SELECT * FROM t");
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n",
    );
    write(&p, "data/t.csv", "id,amount\n1,10\n");
    run(&p).await.unwrap();
    assert_eq!(table(&p, "SELECT * FROM m").await.len(), 1);
}

fn incremental(setting: &str) -> TempProject {
    project(
        "",
        &format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n{setting}SELECT * FROM t"
        ),
    )
}

#[tokio::test]
async fn an_incremental_model_appends_a_column_a_new_file_adds() {
    let p = incremental("-- pqflow: on_schema_change=append_new_columns\n");
    write(&p, "data/t/a.csv", "id,ts\n1,2024-01-01\n");
    run(&p).await.unwrap();
    write(&p, "data/t/b.csv", "id,ts,extra\n2,2024-01-02,x\n");
    run(&p).await.unwrap();
    let ctx = SessionContext::new();
    let out = p.path().join("out/m");
    ctx.register_parquet("m", out.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT id, extra FROM m ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let cells: Vec<(String, bool)> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|i| {
                (
                    array_value_to_string(b.column(0), i).unwrap(),
                    b.column(1).is_null(i),
                )
            })
        })
        .collect();
    assert_eq!(cells, [("1".to_string(), true), ("2".to_string(), false)]);
}

#[tokio::test]
async fn an_incremental_model_fails_on_an_added_column_by_default() {
    let p = incremental("");
    write(&p, "data/t/a.csv", "id,ts\n1,2024-01-01\n");
    run(&p).await.unwrap();
    write(&p, "data/t/b.csv", "id,ts,extra\n2,2024-01-02,x\n");
    let err = run_error(&p).await;
    assert!(err.contains("--full-refresh"), "{err}");
}

#[tokio::test]
async fn catalog_lists_the_union_columns() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/v1.csv", V1);
    write(
        &p,
        "data/t/v2.csv",
        "id,qty,amount,updated_at,extra\n2,5,20,2024-01-02,x\n",
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let json = to_json(&catalog(p.path(), &cfg, &dag).await.unwrap()).unwrap();
    let doc: serde_json::Value = serde_json::from_str(&json).unwrap();
    let names: Vec<&str> = doc["sources"][0]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["id", "amount", "qty", "updated_at", "extra"]);
}

#[tokio::test]
async fn a_unit_test_given_table_has_the_union_columns() {
    let p = project("", "SELECT id, extra FROM t");
    p.write(
        "pqflow.toml",
        &format!(
            "{}[unit_tests.u]\nmodel = \"m\"\ngiven.t = [{{ id = 1, amount = 10, qty = 1, updated_at = \"2024-01-01\", extra = \"x\" }}]\nexpect = [{{ id = 1, extra = \"x\" }}]\n",
            std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap()
        ),
    );
    write(&p, "data/t/v1.csv", V1);
    write(
        &p,
        "data/t/v2.csv",
        "id,qty,amount,updated_at,extra\n2,5,20,2024-01-02,x\n",
    );
    let (cfg, dag) = load_project(p.path()).unwrap();
    let outcomes = unit_tests::run(p.path(), &cfg, &dag).await.unwrap();
    assert!(outcomes[0].passed(), "{outcomes:?}");
}

#[tokio::test]
async fn whole_numbers_widen_to_decimals_in_csv() {
    let p = project("", "SELECT id, amount FROM t");
    write(&p, "data/t/a.csv", "id,amount\n1,10\n");
    write(&p, "data/t/b.csv", "id,amount\n2,2.5\n");
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY id").await,
        strings(&[&["1", "10.0"], &["2", "2.5"]])
    );
}

#[tokio::test]
async fn file_names_with_url_characters_are_all_read() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a#1.csv", "id,amount\n1,10\n");
    write(&p, "data/t/q?1.csv", "id,amount\n2,20\n");
    write(&p, "data/t/sp ace.csv", "id,amount\n3,30\n");
    write(&p, "data/t/b.csv", "amount,id\n40,4\n");
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT * FROM m ORDER BY id").await,
        strings(&[&["1", "10"], &["2", "20"], &["3", "30"], &["4", "40"]])
    );
}

/// Write `sql` as `rel`, in the format `stored` names.
async fn copy(p: &TempProject, rel: &str, stored: &str, sql: &str) {
    let path = p.path().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let sql = format!("COPY ({sql}) TO '{}' STORED AS {stored}", path.display());
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

fn folder(format: &str, model: &str) -> TempProject {
    let p = project("", model);
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nt = {{ path = \"data/t\", format = \"{format}\" }}\n"
        ),
    );
    p
}

const BINARY: [(&str, &str); 3] = [("parquet", "PARQUET"), ("json", "JSON"), ("arrow", "ARROW")];

#[tokio::test]
async fn every_format_matches_by_name_and_widens_whole_numbers() {
    for (format, stored) in BINARY {
        let p = folder(format, "SELECT * FROM t WHERE amount > 1");
        copy(
            &p,
            &format!("data/t/a.{format}"),
            stored,
            "SELECT 1 AS id, 10 AS amount, 7 AS qty",
        )
        .await;
        copy(
            &p,
            &format!("data/t/b.{format}"),
            stored,
            "SELECT 5 AS qty, 2.5 AS amount, 2 AS id, 'x' AS note",
        )
        .await;
        run(&p).await.unwrap_or_else(|e| panic!("{format}: {e:?}"));
        // DataFusion lists one JSON file's columns by name, or as the file has them when the
        // substrait feature turns on serde_json's `preserve_order`.
        let expected = match format {
            "json" if !cfg!(feature = "substrait") => ["amount", "id", "qty", "note"],
            _ => ["id", "amount", "qty", "note"],
        };
        assert_eq!(columns(&p).await, expected, "{format}");
        assert_eq!(
            table(&p, "SELECT id, amount, qty, note FROM m ORDER BY id").await,
            strings(&[&["1", "10.0", "7", "NULL"], &["2", "2.5", "5", "x"]]),
            "{format}"
        );
    }
}

#[tokio::test]
async fn every_format_names_the_files_of_a_type_clash() {
    for (format, stored) in BINARY {
        let p = folder(format, "SELECT * FROM t");
        let file = |f: &str| format!("data/t/{f}.{format}");
        copy(&p, &file("a"), stored, "SELECT 1 AS id, 10 AS amount").await;
        copy(&p, &file("b"), stored, "SELECT 2 AS id, 'ten' AS amount").await;
        let err = run_error(&p).await;
        let (a, b) = (format!("a.{format}"), format!("b.{format}"));
        for part in ["source 't'", "'amount'", "Int64", "Utf8", &a, &b] {
            assert!(err.contains(part), "{format}: {part}: {err}");
        }
    }
}

#[tokio::test]
async fn a_clash_names_the_file_whose_type_does_not_fit() {
    let p = project("", "SELECT * FROM t");
    write(&p, "data/t/a.csv", "id\n1\n");
    write(&p, "data/t/b.csv", "id\n1.5\n");
    write(&p, "data/t/c.csv", "id\nx\n");
    let err = run_error(&p).await;
    assert!(err.contains("Int64 in") && err.contains("a.csv"), "{err}");
    assert!(err.contains("Utf8 in") && err.contains("c.csv"), "{err}");
}

#[tokio::test]
async fn whole_numbers_and_exact_decimals_share_an_exact_decimal() {
    let p = folder("parquet", "SELECT * FROM t");
    let amount = |v: &str, t: &str| format!("SELECT CAST({v} AS {t}) AS amount");
    copy(&p, "data/t/a.parquet", "PARQUET", &amount("3", "INT")).await;
    copy(
        &p,
        "data/t/b.parquet",
        "PARQUET",
        &amount("2.25", "DECIMAL(5, 2)"),
    )
    .await;
    copy(
        &p,
        "data/t/c.parquet",
        "PARQUET",
        &amount("9000000000", "BIGINT"),
    )
    .await;
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT amount, arrow_typeof(amount) FROM m ORDER BY 1").await,
        strings(&[
            &["2.25", "Decimal128(21, 2)"],
            &["3.00", "Decimal128(21, 2)"],
            &["9000000000.00", "Decimal128(21, 2)"],
        ])
    );
}

#[tokio::test]
async fn a_json_type_that_first_differs_after_many_rows_is_found() {
    let p = folder("json", "SELECT SUM(n) AS total, COUNT(late) AS late FROM t");
    write(&p, "data/t/a.json", &"{\"n\": 1}\n".repeat(1500));
    write(&p, "data/t/b.json", "{\"n\": 0.5, \"late\": true}\n");
    run(&p).await.unwrap();
    assert_eq!(
        table(&p, "SELECT * FROM m").await,
        strings(&[&["1500.5", "1"]])
    );
}

#[tokio::test]
async fn parquet_folders_that_agree_keep_filter_pushdown() {
    for amount in ["2", "2.5"] {
        let p = folder("parquet", "SELECT id FROM t WHERE amount > 1");
        copy(
            &p,
            "data/t/a.parquet",
            "PARQUET",
            "SELECT 1 AS id, 1 AS amount",
        )
        .await;
        let sql = format!("SELECT 2 AS id, {amount} AS amount");
        copy(&p, "data/t/b.parquet", "PARQUET", &sql).await;
        let (cfg, dag) = load_project(p.path()).unwrap();
        let plan = runner::explain(p.path(), &cfg, &dag, "m").await.unwrap();
        assert!(
            plan.contains("DataSourceExec") && plan.contains("predicate=amount"),
            "{plan}"
        );
    }
}
