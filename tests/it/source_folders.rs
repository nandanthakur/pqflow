//! A source that is a folder reads its subfolders too, by the same rule in every format,
//! whether the columns of its files differ or not. What isn't read counts for nothing else.

use crate::common::workbook::{xlsx, Cell};
use crate::common::{ids, TempProject};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::parquet::arrow::ArrowWriter;
use pqflow::internals::watch::{self, Changes};
use pqflow::internals::{checks, load_project, runner, Loaded, Work};
use pqflow::{Project, RunOptions};
use std::fs::File;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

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

/// A project whose source has files that are nine days old, one at each of `paths`, and
/// should have one of the last 24 hours.
fn old_project(format: &str, options: &str, paths: &[&str]) -> TempProject {
    let p = project(format, &format!(", freshness = \"24h\"{options}"));
    for path in paths {
        save(&p, path, &file(format, "1", false));
        let saved = File::options()
            .write(true)
            .open(p.path().join("data").join(path));
        let nine_days = Duration::from_secs(9 * 24 * 60 * 60);
        let modified = SystemTime::now() - nine_days;
        saved.unwrap().set_modified(modified).unwrap();
    }
    p
}

/// Whether a run builds the model `m`, which it doesn't while that is up to date.
async fn builds(loaded: &Loaded) -> bool {
    let options = runner::RunOptions {
        skip_up_to_date: true,
        ..Default::default()
    };
    let stats = runner::run_with(&Work::on(loaded), &options).await.unwrap();
    !stats.is_empty()
}

async fn is_fresh(loaded: &Loaded) -> bool {
    let outcomes = checks::run_freshness(loaded, SystemTime::now()).await;
    outcomes.unwrap()[0].passed()
}

/// Whether a run, the freshness check and watch mode notice a new file at `path`.
async fn noticed(p: &TempProject, path: &str, bytes: &[u8]) -> [bool; 3] {
    let loaded = load_project(p.path()).unwrap();
    assert!(builds(&loaded).await);
    assert!(!builds(&loaded).await);
    assert!(!is_fresh(&loaded).await);
    let before = watch::snapshot(p.path(), Some(&loaded));

    save(p, path, bytes);
    let after = watch::snapshot(p.path(), Some(&loaded));
    let changes = watch::changes(&loaded, &before, &after);
    [
        builds(&loaded).await,
        is_fresh(&loaded).await,
        changes != Changes::Nothing,
    ]
}

#[tokio::test]
async fn a_file_that_is_read_is_noticed() {
    for format in FORMATS {
        for name in ["b", "_b", "x/b", "x/_day=1/b"] {
            let p = old_project(format, "", &[&format!("a.{format}")]);
            let path = format!("{name}.{format}");
            let new = noticed(&p, &path, &file(format, "2", false)).await;
            assert_eq!(new, [true; 3], "{path}");
        }
    }
}

#[tokio::test]
async fn a_file_that_is_not_read_is_not_noticed() {
    for format in FORMATS {
        let other = if format == "csv" { "b.json" } else { "b.csv" };
        for path in [
            ".DS_Store".to_string(),
            "_SUCCESS".to_string(),
            "x/notes.txt".to_string(),
            other.to_string(),
            format!("b.{format}.tmp"),
            format!("_old/b.{format}"),
            format!("x/.copies/y/b.{format}"),
        ] {
            let p = old_project(format, "", &[&format!("a.{format}")]);
            let new = noticed(&p, &path, &file(format, "2", false)).await;
            assert_eq!(new, [false; 3], "{path} beside a.{format}");
        }
    }
}

#[tokio::test]
async fn the_lock_of_an_open_workbook_is_not_noticed() {
    let p = old_project("xlsx", "", &["a.xlsx"]);
    assert_eq!(noticed(&p, "~$a.xlsx", b"lock").await, [false; 3]);
}

#[tokio::test]
async fn only_files_of_the_compression_that_is_set_are_noticed() {
    let p = old_project("csv", ", compression = \"none\"", &["a.csv"]);
    assert_eq!(noticed(&p, "b.csv.gz", b"never read").await, [false; 3]);
    let p = old_project("csv", ", compression = \"none\"", &["a.csv"]);
    assert_eq!(noticed(&p, "b.csv", b"id\n2\n").await, [true; 3]);
}

/// An empty file is one that was delivered, with no rows in it.
#[tokio::test]
async fn an_empty_file_is_noticed() {
    let p = old_project("csv", "", &["a.csv"]);
    assert_eq!(noticed(&p, "b.csv", b"").await, [true; 3]);
}

#[tokio::test]
async fn a_source_that_is_one_file_is_noticed_whatever_it_is_called() {
    let p = old_project("csv", "", &["_x/export.txt"]);
    let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
    let config = config.replace("\"data\"", "\"data/_x/export.txt\"");
    p.write("pqflow.toml", &config);
    assert_eq!(noticed(&p, "_x/export.txt", b"id\n2\n3\n").await, [true; 3]);
}

#[tokio::test]
async fn a_folder_without_a_file_that_is_read_is_not_fresh() {
    let p = project("csv", ", freshness = \"24h\"");
    save(&p, ".DS_Store", b"x");
    let loaded = load_project(p.path()).unwrap();
    let outcomes = checks::run_freshness(&loaded, SystemTime::now()).await;
    let detail = outcomes.unwrap()[0].detail();
    assert!(detail.starts_with("no files at"), "{detail}");
}
