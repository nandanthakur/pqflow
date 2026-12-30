//! A source that is a folder reads its subfolders too, by the same rule in every format,
//! whether the columns of its files differ or not.

use crate::common::workbook::{xlsx, Cell};
use crate::common::{ids, TempProject};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::parquet::arrow::ArrowWriter;
use pqflow::{Project, RunOptions};
use std::sync::Arc;

const FORMATS: [&str; 5] = ["csv", "json", "parquet", "arrow", "xlsx"];

/// A file with the row `id`, and with a column `n` as well when it is `wide`.
fn file(format: &str, id: &'static str, wide: bool) -> Vec<u8> {
    let number = |text: &str| Arc::new(Int64Array::from(vec![text.parse::<i64>().unwrap()]));
    let mut columns = vec![("id", number(id) as ArrayRef)];
    if wide {
        columns.push(("n", number("7")));
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    match (format, wide) {
        ("csv", false) => format!("id\n{id}\n").into(),
        ("csv", true) => format!("id,n\n{id},7\n").into(),
        ("json", false) => format!("{{\"id\": {id}}}\n").into(),
        ("json", true) => format!("{{\"id\": {id}, \"n\": 7}}\n").into(),
        ("parquet", _) => {
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        }
        ("arrow", _) => {
            let mut writer = FileWriter::try_new(Vec::new(), &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
            writer.into_inner().unwrap()
        }
        ("xlsx", false) => xlsx(&[("a", vec![vec![Cell::Text("id")], vec![Cell::Number(id)]])]),
        ("xlsx", true) => xlsx(&[(
            "a",
            vec![
                vec![Cell::Text("id"), Cell::Text("n")],
                vec![Cell::Number(id), Cell::Number("7")],
            ],
        )]),
        _ => unreachable!("{format}"),
    }
}

/// A project whose model `m` has the ids of the source `t`, the folder `data`.
fn project(format: &str, options: &str) -> TempProject {
    let p = TempProject::new();
    let name = if format == "xlsx" { "excel" } else { format };
    let source = format!("{{ path = \"data\", format = \"{name}\"{options} }}");
    let config = format!("output_dir = \"out\"\n[sources]\nt = {source}\n");
    p.write("pqflow.toml", &config);
    p.write("models/m.sql", "SELECT id FROM t");
    p
}

fn save(p: &TempProject, path: &str, bytes: &[u8]) {
    let path = p.path().join("data").join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

async fn run(p: &TempProject) -> Vec<i64> {
    let project = Project::load(p.path()).unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    ids(&p.path().join("out/m.parquet")).await
}

/// The ids that are read from `files`: the path of each without its extension, its id, and
/// whether it is wide.
async fn read(format: &str, files: &[(&str, &'static str, bool)]) -> Vec<i64> {
    let p = project(format, "");
    for (path, id, wide) in files {
        save(&p, &format!("{path}.{format}"), &file(format, id, *wide));
    }
    run(&p).await
}

#[tokio::test]
async fn files_below_are_read_when_all_agree() {
    for format in FORMATS {
        let files = [
            ("a", "1", false),
            ("x/a", "2", false),
            ("x/y/a", "3", false),
        ];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

#[tokio::test]
async fn files_below_are_read_when_their_columns_differ() {
    for format in FORMATS {
        let files = [("a", "1", false), ("x/a", "2", true), ("x/y/a", "3", false)];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

#[tokio::test]
async fn files_only_below_are_read() {
    for format in FORMATS {
        let files = [("x/a", "1", false), ("y/a", "2", false)];
        assert_eq!(read(format, &files).await, [1, 2], "{format}");
    }
}

#[tokio::test]
async fn folders_that_start_with_a_dot_or_an_underscore_are_left_out() {
    for format in FORMATS {
        for wide in [false, true] {
            let files = [
                ("a", "1", false),
                ("x/a", "2", wide),
                (".ipynb_checkpoints/a", "8", false),
                ("x/_temporary/y/a", "9", false),
            ];
            assert_eq!(read(format, &files).await, [1, 2], "{format} {wide}");
        }
    }
}

#[tokio::test]
async fn files_at_the_top_are_read_whatever_they_are_called() {
    for format in FORMATS {
        let files = [("a", "1", false), ("_b", "2", false), (".c", "3", false)];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

/// DataFusion lets folders with a `=` through by itself, so their files must not come twice.
#[tokio::test]
async fn files_in_folders_of_a_partition_are_read_once() {
    for format in FORMATS {
        let files = [
            ("a", "1", false),
            ("_day=1/a", "2", false),
            ("_day=1/x/a", "3", false),
            ("x/day=1/a", "4", false),
        ];
        assert_eq!(read(format, &files).await, [1, 2, 3, 4], "{format}");
    }
}

#[tokio::test]
async fn a_folder_can_have_any_name() {
    for format in FORMATS {
        let files = [
            ("a", "1", false),
            ("Köln #1/a", "2", false),
            ("50% [new]?/a", "3", false),
        ];
        assert_eq!(read(format, &files).await, [1, 2, 3], "{format}");
    }
}

/// Without a header the columns go by position, which is a way of its own through the code.
#[tokio::test]
async fn files_without_a_header_are_read_below_too() {
    let p = project("csv", ", has_header = false");
    p.write("models/m.sql", "SELECT column_1 AS id FROM t");
    save(&p, "a.csv", b"1,x\n");
    save(&p, "x/a.csv", b"2,y\n");
    assert_eq!(run(&p).await, [1, 2]);
}

#[tokio::test]
async fn compressed_files_in_a_folder_that_is_left_out_dont_count() {
    let p = project("csv", "");
    save(&p, "a.csv", b"id\n1\n");
    save(&p, "_old/a.csv.gz", b"never read");
    assert_eq!(run(&p).await, [1]);
}
