//! `file_name` of a source: a column with the file that each row comes from.

use crate::common::workbook::{xlsx, Cell};
use crate::common::TempProject;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::sync::Arc;

const FORMATS: [&str; 5] = ["csv", "json", "parquet", "arrow", "xlsx"];

/// A file with a row for each of `ids`, whose column `id` is second when it is `wide`.
fn file(format: &str, ids: &[i64], wide: bool) -> Vec<u8> {
    let number = |ids: &[i64]| Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef;
    let mut columns = vec![("id", number(ids))];
    if wide {
        columns.insert(0, ("n", number(&vec![7; ids.len()])));
    }
    let names: Vec<&str> = columns.iter().map(|(name, _)| *name).collect();
    let batch = RecordBatch::try_from_iter(columns.clone()).unwrap();
    let lines = |of: &dyn Fn(i64) -> String| -> String { ids.iter().map(|id| of(*id)).collect() };
    match format {
        "csv" if wide => format!("n,id\n{}", lines(&|id| format!("7,{id}\n"))).into(),
        "csv" => format!("id\n{}", lines(&|id| format!("{id}\n"))).into(),
        "json" if wide => lines(&|id| format!("{{\"n\": 7, \"id\": {id}}}\n")).into(),
        "json" => lines(&|id| format!("{{\"id\": {id}}}\n")).into(),
        "parquet" => {
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        }
        "arrow" => {
            let mut writer = FileWriter::try_new(Vec::new(), &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
            writer.into_inner().unwrap()
        }
        "xlsx" => {
            let mut rows = vec![names.iter().map(|name| Cell::Text(name)).collect()];
            for id in ids {
                // `Cell` has only constants.
                let id = id.to_string().leak();
                rows.push(match wide {
                    true => vec![Cell::Number("7"), Cell::Number(id)],
                    false => vec![Cell::Number(id)],
                });
            }
            xlsx(&[("a", rows)])
        }
        _ => unreachable!("{format}"),
    }
}

/// A project whose source `t` has `path` and `keys`, and whose model `m` is `sql`.
fn project(format: &str, path: &str, keys: &str, sql: &str) -> TempProject {
    let project = TempProject::new();
    configure(&project, format, path, keys);
    project.write("models/m.sql", sql);
    project
}

fn configure(project: &TempProject, format: &str, path: &str, keys: &str) {
    let format = if format == "xlsx" { "excel" } else { format };
    let source = format!("t = {{ path = \"{path}\", format = \"{format}\"{keys} }}");
    let config = format!("output_dir = \"out\"\n[sources]\n{source}\n");
    project.write("pqflow.toml", &config);
}

fn put(project: &TempProject, path: &str, content: &[u8]) {
    let path = project.path().join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// How many models a run built that skips what is up to date.
async fn run(project: &TempProject) -> anyhow::Result<usize> {
    let loaded = load_project(project.path())?;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let built = runner::run_with(&Work::on(&loaded), &options).await?;
    Ok(built.len())
}

/// The rows of `m`, each with its cells between bars.
async fn rows(project: &TempProject) -> Vec<String> {
    run(project).await.unwrap();
    let ctx = SessionContext::new();
    let file = project.path().join("out/m.parquet");
    let options = ParquetReadOptions::default();
    let frame = ctx.read_parquet(file.to_str().unwrap(), options).await;
    let mut rows = Vec::new();
    for batch in frame.unwrap().collect().await.unwrap() {
        for row in 0..batch.num_rows() {
            let cells = (batch.columns().iter()).map(|c| array_value_to_string(c, row).unwrap());
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    rows
}

const NAMED: &str = ", file_name = \"file\"";

/// The files of a folder, two of them in subfolders and one with an odd name.
fn put_folder(project: &TempProject, format: &str, wide: bool) {
    put(
        project,
        &format!("data/t/a.{format}"),
        &file(format, &[1, 2], false),
    );
    put(
        project,
        &format!("data/t/b #1 é%20.{format}"),
        &file(format, &[3], wide),
    );
    put(
        project,
        &format!("data/t/x/a.{format}"),
        &file(format, &[4], false),
    );
    put(
        project,
        &format!("data/t/d=1/a.{format}"),
        &file(format, &[5], false),
    );
}

#[tokio::test]
async fn each_row_has_its_file_in_every_format() {
    for format in FORMATS {
        for wide in [false, true] {
            let p = project(
                format,
                "data/t",
                NAMED,
                "SELECT id, file FROM t ORDER BY id",
            );
            put_folder(&p, format, wide);
            let expected = [
                format!("1|a.{format}"),
                format!("2|a.{format}"),
                format!("3|b #1 é%20.{format}"),
                format!("4|x/a.{format}"),
                format!("5|d=1/a.{format}"),
            ];
            assert_eq!(rows(&p).await, expected, "{format}, wide: {wide}");
        }
    }
}

#[tokio::test]
async fn a_single_file_has_its_name() {
    for format in FORMATS {
        let path = format!("data/one/a b.{format}");
        let p = project(format, &path, NAMED, "SELECT * FROM t ORDER BY id");
        put(&p, &path, &file(format, &[1], false));
        assert_eq!(rows(&p).await, [format!("1|a b.{format}")]);
    }
}

#[tokio::test]
async fn it_is_the_last_column() {
    for format in FORMATS {
        let p = project(format, "data/t", NAMED, "SELECT * FROM t WHERE id = 3");
        put_folder(&p, format, true);
        let row = &rows(&p).await[0];
        assert!(row.ends_with(&format!("|b #1 é%20.{format}")), "{row}");
    }
}

/// The column is only known where a file is opened, so each of these has to bring it there.
#[tokio::test]
async fn any_query_may_use_it() {
    let queries = [
        ("SELECT id FROM t WHERE file = 'a.F' ORDER BY id", "1 2"),
        ("SELECT id FROM t WHERE file LIKE 'x/%'", "4"),
        ("SELECT id FROM t WHERE id > 3 AND file <> 'x/a.F'", "5"),
        ("SELECT file FROM t WHERE id = 4", "x/a.F"),
        (
            "SELECT file FROM t WHERE id > 3 ORDER BY id DESC LIMIT 1",
            "d=1/a.F",
        ),
        (
            "SELECT file FROM (SELECT * FROM t ORDER BY id LIMIT 1)",
            "a.F",
        ),
        ("SELECT count(DISTINCT file) FROM t", "4"),
        ("SELECT count(*) FROM t GROUP BY file ORDER BY 1", "1 1 1 2"),
        ("SELECT max(file) FROM t", "x/a.F"),
        (
            "SELECT l.file FROM t l JOIN t r ON l.file = r.file AND l.id < r.id",
            "a.F",
        ),
        (
            "SELECT l.id FROM t l LEFT JOIN t r ON l.id = r.id + 1 WHERE r.file = 'x/a.F'",
            "5",
        ),
        (
            "SELECT id FROM t WHERE file IN (SELECT max(file) FROM t)",
            "4",
        ),
        (
            "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY file ORDER BY id) AS n \
             FROM t) WHERE n = 2",
            "2",
        ),
        (
            "SELECT file || upper(file) FROM t WHERE id = 1 UNION ALL \
             SELECT file FROM t WHERE id = 1 ORDER BY 1",
            "a.F a.FA.U",
        ),
        ("SELECT id FROM t ORDER BY file DESC, id LIMIT 2", "4 5"),
        // Files are left out by their name, but only where no row of theirs can match.
        (
            "SELECT id FROM t WHERE file = 'x/a.F' OR id = 1 ORDER BY id",
            "1 4",
        ),
        (
            "SELECT id FROM t WHERE NOT (file LIKE '%a.F') ORDER BY id",
            "3",
        ),
        ("SELECT id FROM t WHERE file IS NULL", ""),
        (
            "SELECT id FROM t WHERE nullif(file, 'a.F') > 'c' ORDER BY id",
            "4 5",
        ),
        (
            "SELECT id FROM t WHERE file > 'a' AND id > 1 ORDER BY id LIMIT 2",
            "2 3",
        ),
        ("SELECT count(*) FROM t WHERE file >= 'd'", "2"),
        ("SELECT count(*) FROM t WHERE file = 'none'", "0"),
        (
            "SELECT count(*) FROM t WHERE file > 'd' AND random() < 2",
            "2",
        ),
    ];
    for format in FORMATS {
        for wide in [false, true] {
            let p = project(format, "data/t", NAMED, "SELECT 1 AS id");
            put_folder(&p, format, wide);
            for (sql, expected) in queries {
                let in_format = |text: &str| {
                    let upper = format.to_uppercase();
                    text.replace(".F", &format!(".{format}"))
                        .replace(".U", &format!(".{upper}"))
                };
                p.write("models/m.sql", &in_format(sql));
                let rows = rows(&p).await.join(" ");
                assert_eq!(rows, in_format(expected), "{format}, wide: {wide}: {sql}");
            }
        }
    }
}

/// Of files that differ, DataFusion 56 casts every name before it looks at the condition.
#[tokio::test]
async fn a_condition_can_keep_a_name_from_failing() {
    let sql = "SELECT id FROM t WHERE \
               CASE WHEN file LIKE 'd=%' THEN CAST(substr(file, 3, 1) AS INT) END = 1";
    for format in FORMATS {
        let p = project(format, "data/t", NAMED, sql);
        put_folder(&p, format, false);
        assert_eq!(rows(&p).await, ["5"], "{format}");
    }
}

/// Leaving the file out instead would lose its rows without a word.
#[tokio::test]
async fn a_name_that_a_filter_fails_for_is_an_error() {
    for format in FORMATS {
        for wide in [false, true] {
            let sql = "SELECT id FROM t WHERE CAST(substr(file, 3, 1) AS INT) = 1";
            let p = project(format, "data/t", NAMED, sql);
            put_folder(&p, format, wide);
            let error = format!("{:#}", run(&p).await.unwrap_err());
            assert!(
                error.contains("Cannot cast"),
                "{format}, wide: {wide}: {error}"
            );
        }
    }
}

#[tokio::test]
async fn a_large_file_that_is_read_in_parts_keeps_its_name() {
    let sql = "SELECT file, count(*) AS n, sum(id) AS s FROM t GROUP BY file ORDER BY file";
    let ids: Vec<i64> = (0..1_500_000).collect();
    for format in ["csv", "parquet"] {
        let p = project(format, "data/t", NAMED, sql);
        put(
            &p,
            &format!("data/t/a.{format}"),
            &file(format, &[1], false),
        );
        put(
            &p,
            &format!("data/t/large.{format}"),
            &file(format, &ids, false),
        );
        let expected = [
            format!("a.{format}|1|1"),
            format!("large.{format}|1500000|1124999250000"),
        ];
        assert_eq!(rows(&p).await, expected);
    }
}

#[tokio::test]
async fn a_column_of_the_same_name_is_an_error() {
    let expected = "source 't' already has a column 'id'; give file_name another name";
    for format in FORMATS {
        for wide in [false, true] {
            let p = project(format, "data/t", ", file_name = \"id\"", "SELECT * FROM t");
            put_folder(&p, format, wide);
            let error = format!("{:#}", run(&p).await.unwrap_err());
            assert!(error.contains(expected), "{format}, wide: {wide}: {error}");
        }
    }
}

#[tokio::test]
async fn another_setting_or_file_name_builds_the_models_again() {
    let p = project("csv", "data/t", "", "SELECT * FROM t");
    put(&p, "data/t/a.csv", b"id\n1\n");
    assert_eq!(run(&p).await.unwrap(), 1);
    for (keys, built) in [
        (NAMED, 1),
        (NAMED, 0),
        (", file_name = \"Origin\"", 1),
        ("", 1),
    ] {
        configure(&p, "csv", "data/t", keys);
        assert_eq!(run(&p).await.unwrap(), built, "{keys}");
    }
    configure(&p, "csv", "data/t", NAMED);
    assert_eq!(rows(&p).await, ["1|a.csv"]);
    let folder = p.path().join("data/t");
    std::fs::rename(folder.join("a.csv"), folder.join("b.csv")).unwrap();
    assert_eq!(rows(&p).await, ["1|b.csv"]);
}

#[tokio::test]
async fn the_catalog_has_the_column() {
    let p = project("csv", "data/t", NAMED, "SELECT * FROM t");
    put(&p, "data/t/a.csv", b"id\n1\n");
    let loaded = load_project(p.path()).unwrap();
    let json = to_json(&catalog(&Work::on(&loaded)).await.unwrap()).unwrap();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let columns = json["sources"][0]["columns"].as_array().unwrap();
    let names: Vec<_> = columns
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["id", "file"], "{json}");
}

#[tokio::test]
async fn a_pattern_says_which_files_are_read() {
    for format in FORMATS {
        for (wide, keys) in [(false, ""), (true, ""), (false, ", encoding = \"latin-1\"")] {
            if !keys.is_empty() && !["csv", "json"].contains(&format) {
                continue;
            }
            let keys = format!("{NAMED}{keys}, files = \"bill-*.txt\"");
            let sql = "SELECT id, file FROM t ORDER BY id";
            let p = project(format, "data/t", &keys, sql);
            put(&p, "data/t/bill-1.txt", &file(format, &[1], false));
            put(&p, "data/t/x/bill-#2.txt", &file(format, &[2], wide));
            put(&p, "data/t/d=1/bill-.txt", &file(format, &[3], false));
            put(&p, "data/t/_old/bill-4.txt", b"not read");
            put(&p, "data/t/notes.txt", b"not read");
            put(&p, &format!("data/t/bill-5.{format}"), b"not read");
            let expected = ["1|bill-1.txt", "2|x/bill-#2.txt", "3|d=1/bill-.txt"];
            assert_eq!(rows(&p).await, expected, "{format}{keys}, wide: {wide}");
            // A file that isn't read counts for nothing.
            put(&p, "data/t/notes.txt", b"changed");
            assert_eq!(run(&p).await.unwrap(), 0, "{format}{keys}");
            put(&p, "data/t/bill-6.txt", &file(format, &[6], false));
            assert_eq!(run(&p).await.unwrap(), 1, "{format}{keys}");
        }
    }
}

#[tokio::test]
async fn a_pattern_is_for_a_folder() {
    let p = project(
        "csv",
        "data/t.csv",
        ", files = \"*.txt\"",
        "SELECT id FROM t",
    );
    put(&p, "data/t.csv", b"id\n1\n");
    let error = format!("{:#}", run(&p).await.unwrap_err());
    assert!(
        error.contains("files = \"*.txt\" is for a folder"),
        "{error}"
    );
}
