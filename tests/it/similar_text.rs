//! Names in two spellings: `unaccent` and `jaro_winkler_similarity`.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};

const CUSTOMERS: &str = "id,name,postcode\n1,Müller,1010\n2,Mu\u{308}ller,1010\n3,Muller,1010\n\
                         4,,1010\n5,Martha Jones,8000\n6,Marhta Jones,8000\n7,Peter Smith,8000\n";

async fn run(sql: &str) -> anyhow::Result<TempProject> {
    let p = TempProject::new();
    let config = "output_dir = \"out\"\n[sources]\ncustomers = \"customers.csv\"\n";
    p.write("pqflow.toml", config);
    p.write("customers.csv", CUSTOMERS);
    p.write("models/m.sql", sql);
    let loaded = load_project(p.path())?;
    runner::run_with(&Work::on(&loaded), &RunOptions::default()).await?;
    Ok(p)
}

async fn rows(sql: &str) -> Vec<String> {
    let p = run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    let file = p.path().join("out/m.parquet");
    let options = ParquetReadOptions::default();
    let ctx = SessionContext::new();
    let frame = ctx.read_parquet(file.to_str().unwrap(), options).await;
    let mut rows = Vec::new();
    for batch in frame.unwrap().collect().await.unwrap() {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|c| match c.is_null(row) {
                true => "NULL".to_string(),
                false => array_value_to_string(c, row).unwrap(),
            });
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    rows
}

#[tokio::test]
async fn one_name_with_and_without_its_accent_is_one_group() {
    let sql = "SELECT unaccent(name) AS plain, COUNT(*) AS n FROM customers \
               WHERE postcode = 1010 GROUP BY 1 ORDER BY 1";
    assert_eq!(rows(sql).await, ["Muller|3", "NULL|1"]);
    let sql = "SELECT unaccent('Łódź, Straße') AS a, unaccent(NULL) AS b";
    assert_eq!(rows(sql).await, ["Lodz, Strasse|NULL"]);
}

#[tokio::test]
async fn a_typing_mistake_is_found_and_another_name_is_not() {
    let sql = "SELECT a.id, b.id AS same_as FROM customers a \
               JOIN customers b ON a.postcode = b.postcode AND a.id < b.id \
               WHERE jaro_winkler_similarity(lower(unaccent(a.name)), lower(unaccent(b.name))) > 0.9 \
               ORDER BY 1, 2";
    assert_eq!(rows(sql).await, ["1|2", "1|3", "2|3", "5|6"]);
    let sql = "SELECT round(jaro_winkler_similarity('Martha Jones', 'Marhta Jones'), 2) AS a, \
               jaro_winkler_similarity('a', NULL) AS b, jaro_winkler_similarity('', '') AS c";
    assert_eq!(rows(sql).await, ["0.98|NULL|1.0"]);
}

#[tokio::test]
async fn a_wrong_use_fails_with_what_is_needed() {
    for (sql, expected) in [
        (
            "SELECT unaccent(id) AS v FROM customers",
            "unaccent needs one text",
        ),
        (
            "SELECT jaro_winkler_similarity(name) AS v FROM customers",
            "jaro_winkler_similarity needs two texts",
        ),
    ] {
        let Err(error) = run(sql).await else {
            panic!("{sql} ran")
        };
        let error = format!("{error:#}");
        assert!(error.contains(expected), "{sql}: {error}");
    }
}
