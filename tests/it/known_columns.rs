//! A run reads only the new files of a remote CSV or JSON folder to find their columns, and
//! none when nothing changed. With `file_name`, a filter on the name saves reading the rows of
//! the other files too. Against an in-memory store that counts.

use crate::common::fake_store::FakeStore;
use crate::common::TempProject;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::*;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

struct Remote {
    project: TempProject,
    store: Arc<FakeStore>,
}

impl Remote {
    /// The model `m` has every row of the folder `in/`. `OUT` in `settings` is the bucket.
    fn new(settings: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("known-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        let store = Arc::new(FakeStore::default());
        use_store(Scheme::S3, &bucket, store.clone());
        let project = TempProject::new();
        project.write(
            "pqflow.toml",
            &settings.replace("BUCKET", &format!("s3://{bucket}")),
        );
        project.write("models/m.sql", "SELECT * FROM rows ORDER BY id");
        Self { project, store }
    }

    async fn put(&self, name: &str, text: &str) {
        let key = ObjectPath::from(format!("in/{name}"));
        let text = text.as_bytes().to_vec();
        self.store.put(&key, text.into()).await.unwrap();
    }

    /// How many models were built, and how many reads it took.
    async fn run(&self) -> (usize, u32) {
        self.run_with(true).await
    }

    /// As `run`, when nothing changed but the models are built all the same.
    async fn run_full(&self) -> (usize, u32) {
        self.run_with(false).await
    }

    async fn run_with(&self, skip_up_to_date: bool) -> (usize, u32) {
        self.store.take();
        let loaded = load_project(self.project.path()).unwrap();
        let options = RunOptions {
            skip_up_to_date,
            ..RunOptions::default()
        };
        let stats = runner::run_with(&Work::on(&loaded), &options).await;
        let (_, gets) = self.store.take();
        (stats.unwrap().len(), gets)
    }

    async fn rows(&self) -> String {
        self.rows_in("out/m.parquet").await
    }

    async fn rows_in(&self, output: &str) -> String {
        let ctx = SessionContext::new();
        let path = self.project.path().join(output);
        let table = ctx.read_parquet(path.to_str().unwrap(), ParquetReadOptions::default());
        let rows = table.await.unwrap().collect().await.unwrap();
        pretty_format_batches(&rows).unwrap().to_string()
    }

    fn kept(&self) -> Vec<PathBuf> {
        let folder = self.project.path().join("out/.columns");
        let files = std::fs::read_dir(folder).map(|files| {
            files
                .map(|file| file.unwrap().path())
                .collect::<Vec<PathBuf>>()
        });
        files.unwrap_or_default()
    }
}

const CSV: &str =
    "output_dir = \"out\"\n[sources]\nrows = { path = \"BUCKET/in\", format = \"csv\" }\n";
const JSON: &str =
    "output_dir = \"out\"\n[sources]\nrows = { path = \"BUCKET/in\", format = \"json\" }\n";

#[tokio::test]
async fn only_new_files_are_read_for_their_columns() {
    for (settings, extension, one, two) in [
        (CSV, "csv", "id,a\n1,x\n", "id,a,b\n2,y,1.5\n"),
        (
            JSON,
            "json",
            "{\"id\": 1, \"a\": \"x\"}\n",
            "{\"id\": 2, \"a\": \"y\", \"b\": 1.5}\n",
        ),
        (
            JSON,
            "json",
            "[{\"id\": 1, \"a\": \"x\"}]",
            "[{\"id\": 2, \"a\": \"y\", \"b\": 1.5}]",
        ),
    ] {
        let remote = Remote::new(settings);
        remote.put(&format!("1.{extension}"), one).await;
        remote.put(&format!("2.{extension}"), one).await;
        // One read of each file for its columns, and one for its rows.
        assert_eq!(remote.run().await, (1, 4), "{one}");
        assert_eq!(remote.run().await, (0, 0), "{one}");
        remote.put(&format!("3.{extension}"), one).await;
        assert_eq!(remote.run().await, (1, 4), "{one}");
        assert_eq!(remote.run().await, (0, 0), "{one}");
        remote.put(&format!("4.{extension}"), two).await;
        assert_eq!(remote.run().await, (1, 5), "{one}");
        assert_eq!(remote.run().await, (0, 0), "{one}");
        let rows = remote.rows().await;
        assert!(rows.contains("| 1.5 |") && rows.contains("| y "), "{rows}");
        assert_eq!(remote.kept().len(), 1, "one file for a folder");
    }
}

#[tokio::test]
async fn a_file_that_changed_is_read_again() {
    let remote = Remote::new(CSV);
    remote.put("1.csv", "id,a\n1,x\n").await;
    remote.put("2.csv", "id,a\n2,x\n").await;
    remote.run().await;
    // Of the same size.
    remote.put("2.csv", "id,b\n2,x\n").await;
    let (built, _) = remote.run().await;
    assert_eq!(built, 1);
    let rows = remote.rows().await;
    assert!(rows.starts_with("+----+---+---+\n| id | a | b |"), "{rows}");
}

/// What the columns are depends on how the files are read.
#[tokio::test]
async fn another_setting_of_the_source_reads_them_again() {
    let remote = Remote::new(CSV);
    remote.put("1.csv", "id;a\n1;x\n").await;
    remote.put("2.csv", "id;a\n2;x\n").await;
    remote.project.write("models/m.sql", "SELECT * FROM rows");
    remote.run().await;
    let config = remote.project.path().join("pqflow.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.replace("format = \"csv\"", "format = \"csv\", delimiter = \";\"");
    remote.project.write("pqflow.toml", &text);
    remote.run().await;
    let rows = remote.rows().await;
    assert!(rows.contains("| id | a |"), "{rows}");
}

#[tokio::test]
async fn a_broken_or_missing_one_costs_only_the_reads() {
    let remote = Remote::new(JSON);
    remote.put("1.json", "{\"id\": 1}\n").await;
    remote.put("2.json", "{\"id\": 2}\n").await;
    remote.run().await;
    let kept = remote.kept();
    for text in ["", "not a Parquet file"] {
        std::fs::write(&kept[0], text).unwrap();
        // One that is up to date opens no source, so it doesn't look.
        assert_eq!(remote.run().await, (0, 0));
        // Two reads for the columns and two for the rows, and then only those.
        assert_eq!(remote.run_full().await, (1, 4));
        assert_eq!(remote.run_full().await, (1, 2));
    }
    std::fs::remove_dir_all(kept[0].parent().unwrap()).unwrap();
    assert_eq!(remote.run_full().await, (1, 4));
    assert_eq!(remote.kept(), kept);
}

/// They are next to the outputs, also in a bucket: there a run reads them and the state.
#[tokio::test]
async fn an_output_in_a_bucket_keeps_them_there() {
    let remote = Remote::new(&JSON.replace("\"out\"", "\"BUCKET/out\""));
    for file in 0..20 {
        let row = format!("{{\"id\": {file}}}\n");
        remote.put(&format!("{file}.json"), &row).await;
    }
    remote.run().await;
    let (built, gets) = remote.run().await;
    assert_eq!(built, 0);
    assert!(gets < 10, "{gets} reads");
    assert!(remote.kept().is_empty());
}

#[tokio::test]
async fn files_on_this_machine_need_none() {
    let remote = Remote::new(
        "output_dir = \"out\"\n[sources]\nrows = { path = \"in\", format = \"json\" }\n",
    );
    std::fs::create_dir_all(remote.project.path().join("in")).unwrap();
    remote.project.write("in/1.json", "{\"id\": 1}\n");
    remote.project.write("in/2.json", "{\"id\": 2}\n");
    remote.run().await;
    assert!(remote.kept().is_empty());
}

/// A cache must not stop a run that could do without it.
#[tokio::test]
async fn one_that_cannot_be_written_does_not_stop_the_run() {
    let remote = Remote::new(JSON);
    remote.put("1.json", "{\"id\": 1}\n").await;
    std::fs::create_dir_all(remote.project.path().join("out")).unwrap();
    remote.project.write("out/.columns", "a file, not a folder");
    assert_eq!(remote.run().await, (1, 2));
    assert_eq!(remote.run().await, (0, 0));
    assert_eq!(remote.run_full().await, (1, 2));
}

/// The folder `in/` with a file for each of `days`, whose only row has the day as its `id`.
/// With `differ`, each file has a column of its own, so a CSV folder is a view over its files.
async fn put_days(remote: &Remote, extension: &str, days: &[u32], differ: bool) {
    for day in days {
        let own = if differ {
            format!("a{day}")
        } else {
            "a".into()
        };
        let text = match extension {
            "csv" => format!("id,{own}\n{day},x\n"),
            _ => format!("{{\"id\": {day}, \"{own}\": \"x\"}}\n"),
        };
        let name = format!("dt=2026-07-{day:02}/a.{extension}");
        remote.put(&name, &text).await;
    }
}

fn named(settings: &str) -> String {
    settings.replace("\" }", "\", file_name = \"file\" }")
}

#[tokio::test]
async fn an_append_by_file_name_reads_only_the_new_files() {
    for (settings, extension) in [(CSV, "csv"), (JSON, "json")] {
        for differ in [false, true] {
            let case = format!("{extension}, differ: {differ}");
            let remote = Remote::new(&named(settings));
            remote.project.write(
                "models/m.sql",
                "-- pqflow: materialized=incremental\n-- pqflow: updated_at=file\n\
                 SELECT id, file FROM rows",
            );
            put_days(&remote, extension, &[1, 2, 3, 4], differ).await;
            // Each file once for its columns and once for its rows.
            assert_eq!(remote.run().await, (1, 8), "{case}");
            put_days(&remote, extension, &[5], differ).await;
            assert_eq!(remote.run().await, (1, 2), "{case}");
            assert_eq!(remote.run().await, (0, 0), "{case}");
            let rows = remote.rows_in("out/m").await;
            for day in 1..=5 {
                let row = format!("| {day}  | dt=2026-07-{day:02}/a.{extension}");
                assert_eq!(rows.matches(&row).count(), 1, "{case}: {rows}");
            }
        }
    }
}

#[tokio::test]
async fn a_lookback_by_folder_name_reads_only_the_folders_of_its_window() {
    for (settings, extension) in [(CSV, "csv"), (JSON, "json")] {
        for differ in [false, true] {
            let case = format!("{extension}, differ: {differ}");
            let remote = Remote::new(&named(settings));
            remote.project.write(
                "models/m.sql",
                "-- pqflow: materialized=incremental\n-- pqflow: updated_at=day\n\
                 -- pqflow: partition_by=day\n-- pqflow: lookback=\"1 days\"\n\
                 SELECT id, CAST(substr(file, 4, 10) AS DATE) AS day FROM rows",
            );
            put_days(&remote, extension, &[1, 2, 3, 4, 5, 6], differ).await;
            assert_eq!(remote.run().await, (1, 12), "{case}");
            put_days(&remote, extension, &[7], differ).await;
            // The new one for its columns, and the rows of the 5th, the 6th and the 7th.
            assert_eq!(remote.run().await, (1, 4), "{case}");
            let rows = remote.rows_in("out/m").await;
            for day in 1..=7 {
                assert!(rows.contains(&format!("| {day}  |")), "{case}: {rows}");
            }
        }
    }
}
