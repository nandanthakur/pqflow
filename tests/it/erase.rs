//! `erase_when`: forgetting a person, in the output, its snapshots and its published copy.

use crate::common::TempProject;
use crate::merge::dag_error;
use datafusion::prelude::*;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::event::{Event, Events};
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::path::Path;
use std::sync::{Arc, Mutex};

const HISTORY: &str = "-- pqflow: keep_history=true\n";
const KEY: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=changed\n\
                   -- pqflow: unique_key=id\n";
const ERASE: &str = "-- pqflow: erase_when=\"is_erased\"\n";
const SELECT: &str = "SELECT id, name, is_erased, changed FROM customers";

const FIRST: [&str; 2] = ["1,Anna,false,2026-01-01", "2,Ben,false,2026-01-01"];
const ANN: &str = "1,Annette,false,2026-01-02";
const MARK: &str = "2,,true,2026-01-03";

/// The project of issue 336. Nothing is compressed, so that a name can be found in the files.
fn project(settings: &str, config: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\nkeep_snapshots = 5\ncompression = \"uncompressed\"\n\
             [sources]\ncustomers = \"data/customers.csv\"\n[models.m]\n{config}\n"
        ),
    );
    p.write("models/m.sql", &format!("{KEY}{settings}{SELECT}"));
    source(&p, &FIRST);
    p
}

fn source(p: &TempProject, rows: &[&str]) {
    let rows = rows.join("\n");
    p.write(
        "data/customers.csv",
        &format!("id,name,is_erased,changed\n{rows}\n"),
    );
}

/// Run every model, and return the keys and the snapshots that it says were erased.
async fn run_with(
    p: &TempProject,
    options: RunOptions<'_>,
) -> anyhow::Result<Vec<(Option<usize>, usize)>> {
    let erased = Arc::new(Mutex::new(Vec::new()));
    let seen = erased.clone();
    let events = Events::to(move |event| {
        if let Event::Erased {
            keys, snapshots, ..
        } = event
        {
            seen.lock().unwrap().push((keys, snapshots));
        }
    });
    let loaded = load_project(p.path())?;
    let options = RunOptions { events, ..options };
    runner::run_with(&Work::on(&loaded), &options).await?;
    let erased = erased.lock().unwrap().clone();
    Ok(erased)
}

async fn run(p: &TempProject) -> Vec<(Option<usize>, usize)> {
    run_with(p, RunOptions::default()).await.unwrap()
}

/// How many files below `dir` have `name` in them.
fn files_with(dir: &Path, name: &str) -> usize {
    let mut found = 0;
    for entry in std::fs::read_dir(dir).into_iter().flatten() {
        let path = entry.unwrap().path();
        found += match path.is_dir() {
            true => files_with(&path, name),
            false => {
                let bytes = std::fs::read(&path).unwrap();
                usize::from(bytes.windows(name.len()).any(|b| b == name.as_bytes()))
            }
        };
    }
    found
}

fn in_out(p: &TempProject, name: &str) -> usize {
    files_with(&p.path().join("out"), name)
}

/// The names in the output, by time.
async fn names(p: &TempProject) -> Vec<String> {
    let ctx = SessionContext::new();
    let dir = format!("{}/", p.path().join("out/m").display());
    let options = ParquetReadOptions::default();
    ctx.register_parquet("o", &dir, options).await.unwrap();
    let sql = "SELECT name FROM o ORDER BY changed, name";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap();
    let lines = text.to_string();
    let lines = lines.lines().filter(|l| l.starts_with("| ")).skip(1);
    lines
        .map(|l| l.trim_matches(['|', ' ']).to_string())
        .collect()
}

#[test]
fn it_needs_a_key_and_a_condition() {
    let incremental = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=changed\n";
    let error = dag_error(&format!("{incremental}{ERASE}{SELECT}"));
    let expected = "model 'm' sets erase_when but no unique_key";
    assert!(error.contains(expected), "{error}");
    let empty = ERASE.replace("is_erased", " ");
    let error = dag_error(&format!("{KEY}{empty}{SELECT}"));
    let expected = "model 'm' sets erase_when with no condition";
    assert!(error.contains(expected), "{error}");
}

#[tokio::test]
async fn a_person_is_in_no_file_after_the_run() {
    let publish = "publish = { type = \"file\", path = \"exports/m.csv\" }";
    for (settings, left) in [
        (HISTORY, vec!["Anna", "Annette"]),
        ("", vec!["Annette"]),
        (
            "-- pqflow: partition_by=id\n-- pqflow: keep_history=true\n",
            vec!["Anna", "Annette"],
        ),
    ] {
        let p = project(&format!("{settings}{ERASE}"), publish);
        assert_eq!(run(&p).await, []);
        source(&p, &[ANN, FIRST[1]]);
        assert_eq!(run(&p).await, [], "{settings}");
        // A file of this output or of its snapshot, and the published one.
        assert!(in_out(&p, "Ben") >= 2, "{settings}");
        let exports = p.path().join("exports");
        assert_eq!(files_with(&exports, "Ben"), 1);

        source(&p, &[ANN, MARK]);
        assert_eq!(run(&p).await, [(Some(1), 1)], "{settings}");
        assert_eq!(in_out(&p, "Ben"), 0, "{settings}");
        assert_eq!(files_with(&exports, "Ben"), 0, "{settings}");
        assert_eq!(names(&p).await, left, "{settings}");

        assert_eq!(run(&p).await, [], "there is nothing left to erase");
        assert_eq!(names(&p).await, left, "{settings}");
        let kept = p.path().join("out/.snapshots/m");
        assert_eq!(std::fs::read_dir(kept).unwrap().count(), 1, "{settings}");
    }
}

/// The objects of `store` that have `name` in them.
async fn objects_with(store: &InMemory, name: &str) -> Vec<String> {
    let mut found = Vec::new();
    for object in store.list(None).try_collect::<Vec<_>>().await.unwrap() {
        let bytes = store.get(&object.location).await.unwrap().bytes().await;
        let mut parts = bytes.as_ref().unwrap().windows(name.len());
        if parts.any(|b| b == name.as_bytes()) {
            found.push(object.location.to_string());
        }
    }
    found
}

/// As above with an `output_dir` in object storage, where a copy can be left unfinished, and a
/// snapshot half deleted.
#[tokio::test]
async fn a_person_is_in_no_object_after_the_run() {
    let partitions = "-- pqflow: partition_by=id\n-- pqflow: keep_history=true\n";
    for (n, settings) in [HISTORY, "", partitions].into_iter().enumerate() {
        let (store, bucket) = (Arc::new(InMemory::new()), format!("erase-{n}"));
        use_store(Scheme::S3, &bucket, store.clone());
        let p = project(&format!("{settings}{ERASE}"), "");
        let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
        let remote = format!("output_dir = \"s3://{bucket}/out\"");
        p.write(
            "pqflow.toml",
            &config.replace("output_dir = \"out\"", &remote),
        );
        run(&p).await;
        for day in 2..5 {
            let ann = format!("1,Annette,false,2026-01-0{day}");
            source(&p, &[&ann, FIRST[1]]);
            assert_eq!(run(&p).await, [], "{settings}");
        }
        let kept = objects_with(&store, "Ben").await;
        let kept: Vec<_> = kept.iter().filter(|o| o.contains(".snapshots/")).collect();
        assert_eq!(kept.len(), 3, "{settings}: {kept:?}");
        // The first has lost its manifest and the second an object.
        let snapshot = |path: &str| path.split('/').take(4).collect::<Vec<_>>().join("/");
        let lost = [
            format!("{}/.snapshot", snapshot(kept[0])),
            kept[1].to_string(),
        ];
        for path in lost {
            let path = ObjectPath::parse(path).unwrap();
            store.delete(&path).await.unwrap();
        }

        source(&p, &["1,Annette,false,2026-01-05", "2,,true,2026-01-06"]);
        let options = RunOptions {
            stop: Some(Stop::AfterErase),
            ..RunOptions::default()
        };
        run_with(&p, options).await.unwrap_err();
        let left = objects_with(&store, "Ben").await;
        assert!(!left.is_empty(), "{settings}: the output is as it was");
        assert!(!left.iter().any(|o| o.contains(".snapshots/")), "{left:?}");
        assert_eq!(run(&p).await, [(Some(1), 0)], "{settings}");
        let left = objects_with(&store, "Ben").await;
        assert!(left.is_empty(), "{settings}: {left:?}");
        assert!(!objects_with(&store, "Annette").await.is_empty());
    }
}

/// Once the output is replaced, only the source could say again whom to erase. So the snapshots
/// go first, and what comes after is found by the state.
#[tokio::test]
async fn a_run_that_dies_is_finished_by_the_next() {
    for stop in [
        Stop::AfterErase,
        Stop::AfterBuild,
        Stop::AfterSave,
        Stop::AfterPublish,
    ] {
        let publish = "publish = { type = \"file\", path = \"exports/m.csv\" }";
        let p = project(&format!("{HISTORY}{ERASE}"), publish);
        run(&p).await;
        source(&p, &[ANN, FIRST[1]]);
        run(&p).await;
        source(&p, &[ANN, MARK]);
        let options = RunOptions {
            stop: Some(stop),
            ..RunOptions::default()
        };
        run_with(&p, options).await.unwrap_err();
        // The source has changed again: the mark has gone, except where it is still needed.
        match stop {
            Stop::AfterErase => assert!(in_out(&p, "Ben") > 0),
            _ => source(&p, &["1,Anja,false,2026-01-09"]),
        }
        let options = RunOptions {
            skip_up_to_date: true,
            ..RunOptions::default()
        };
        run_with(&p, options).await.unwrap();
        assert_eq!(in_out(&p, "Ben"), 0, "{stop:?}");
        assert_eq!(files_with(&p.path().join("exports"), "Ben"), 0, "{stop:?}");
    }
}

/// `--full-refresh` reads the mark again, which must not take what came after it.
#[tokio::test]
async fn only_what_is_older_than_the_mark_is_erased() {
    let p = project(&format!("{HISTORY}{ERASE}"), "");
    let again = "2,Benno,false,2026-01-05";
    run(&p).await;
    source(&p, &[FIRST[0], FIRST[1], MARK, again]);
    for full_refresh in [false, true, true] {
        let options = RunOptions {
            full_refresh,
            ..RunOptions::default()
        };
        run_with(&p, options).await.unwrap();
        assert_eq!(names(&p).await, ["Anna", "Benno"], "{full_refresh}");
    }
}

/// The marks are read at once, but adding the setting reads only the newest ones.
#[tokio::test]
async fn a_full_refresh_erases_what_was_marked_before_the_setting() {
    for settings in [HISTORY, ""] {
        let p = project(settings, "");
        run(&p).await;
        source(&p, &[FIRST[0], MARK, "3,Cleo,false,2026-01-04"]);
        run(&p).await;
        p.write("models/m.sql", &format!("{KEY}{settings}{ERASE}{SELECT}"));
        let options = RunOptions {
            full_refresh: true,
            ..RunOptions::default()
        };
        run_with(&p, options).await.unwrap();
        assert_eq!(names(&p).await, ["Anna", "Cleo"], "{settings}");
        assert_eq!(in_out(&p, "Ben"), 0, "{settings}");
    }
}

#[tokio::test]
async fn a_condition_that_erases_everything_fails_and_keeps_all() {
    let all = ERASE.replace("is_erased", "id > 0");
    let p = project(HISTORY, "");
    run(&p).await;
    run(&p).await;
    p.write("models/m.sql", &format!("{KEY}{HISTORY}{all}{SELECT}"));
    let error = run_with(&p, RunOptions::default()).await.unwrap_err();
    let error = format!("{error:#}");
    let expected = "erase_when of model 'm' would erase every row of its output";
    assert!(error.contains(expected), "{error}");
    assert_eq!(names(&p).await, ["Anna", "Ben"]);
    assert!(in_out(&p, "Ben") >= 2);

    let options = RunOptions {
        full_refresh: true,
        ..RunOptions::default()
    };
    assert_eq!(run_with(&p, options).await.unwrap(), [(Some(2), 1)]);
    assert_eq!(in_out(&p, "Ben"), 0);
}

#[tokio::test]
async fn a_snapshot_that_does_not_say_is_deleted() {
    let p = project(&format!("{HISTORY}{ERASE}"), "");
    p.write("models/m.sql", "SELECT name, id AS number FROM customers");
    run(&p).await;
    run(&p).await;
    let out = p.path().join("out");
    std::fs::remove_file(out.join("m.parquet")).unwrap();
    p.write("models/m.sql", &format!("{KEY}{HISTORY}{ERASE}{SELECT}"));
    source(&p, &[FIRST[0], MARK]);
    assert_eq!(run(&p).await, [(Some(0), 1)]);
    assert_eq!(in_out(&p, "Ben"), 0);
}

#[test]
fn a_server_that_keeps_the_rows_is_refused() {
    let url = "url = \"https://example.com/rows\"";
    let refused = |sending: &str| {
        let publish = format!("publish = {{ type = \"http\", {url}, {sending} }}");
        let p = project(&format!("{HISTORY}{ERASE}"), &publish);
        load_project(p.path()).map(drop)
    };
    let error = format!("{:#}", refused("method = \"post\"").unwrap_err());
    assert!(error.contains("needs a delete_url"), "{error}");
    refused("method = \"put\", format = \"csv\"").unwrap();
    let deletes = "method = \"post\", delete_url = \"https://example.com/gone\"";
    refused(deletes).unwrap();
}

const QUARANTINE: &str = "[tests.m]\nname = [{ check = \"not_null\", severity = \"quarantine\" }, \
    { check = { pattern = \"^[A-Z]\" }, severity = \"quarantine\" }]\n";

/// The names in quarantine, by time.
async fn aside(p: &TempProject) -> Vec<String> {
    let loaded = load_project(p.path()).unwrap();
    let sql = "SELECT id, name FROM quarantine.m ORDER BY changed";
    let rows = runner::query(&Work::on(&loaded), sql).await.unwrap();
    let batches = rows.collect().await.unwrap();
    let mut names = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let name =
                datafusion::arrow::util::display::array_value_to_string(batch.column(1), row);
            names.push(name.unwrap());
        }
    }
    names
}

#[tokio::test]
async fn a_person_is_not_in_the_quarantine_either() {
    for (settings, before) in [
        ("", vec!["Ben", "Annette"]),
        ("-- pqflow: partition_by=id\n", vec!["Ben", "Annette"]),
        (HISTORY, vec!["Anna", "Ben", "Annette"]),
    ] {
        let mut left = before.clone();
        left.retain(|name| *name != "Ben");
        let p = project(&format!("{settings}{ERASE}"), QUARANTINE);
        run(&p).await;
        source(&p, &[ANN, "2,ben,false,2026-01-02"]);
        assert_eq!(run(&p).await, []);
        assert_eq!(aside(&p).await, ["ben"], "{settings}");
        assert_eq!(names(&p).await, before, "{settings}");

        // The mark has no name, which would be a bad row, and comes with another one.
        source(&p, &[ANN, "2,benny,false,2026-01-02", MARK]);
        assert_eq!(run(&p).await, [(Some(1), 1)], "{settings}");
        assert!(aside(&p).await.is_empty(), "{settings}");
        assert_eq!(names(&p).await, left, "{settings}");
        for name in ["Ben", "ben"] {
            assert_eq!(in_out(&p, name), 0, "{settings}");
        }
        let options = RunOptions {
            full_refresh: true,
            ..RunOptions::default()
        };
        run_with(&p, options).await.unwrap();
        assert!(aside(&p).await.is_empty(), "{settings}");
    }
}

#[tokio::test]
async fn a_person_only_in_quarantine_is_reported() {
    let p = project(ERASE, QUARANTINE);
    source(&p, &[FIRST[0], "2,ben,false,2026-01-01"]);
    run(&p).await;
    run(&p).await;
    let kept = || {
        std::fs::read_dir(p.path().join("out/.snapshots/m"))
            .unwrap()
            .count()
    };
    let before = kept();
    source(&p, &[FIRST[0], MARK, "2,bea,false,2026-01-04"]);
    assert_eq!(run(&p).await, [(Some(1), 0)]);
    // The row after the mark is another one's.
    assert_eq!(aside(&p).await, ["bea"]);
    assert_eq!(kept(), before + 1, "the output had nothing to erase");
}

#[tokio::test]
async fn a_run_that_dies_after_the_quarantine_still_erases() {
    let p = project(ERASE, QUARANTINE);
    run(&p).await;
    source(&p, &[ANN, FIRST[1], "3,cleo,false,2026-01-02"]);
    run(&p).await;
    source(&p, &[ANN, MARK, "3,,true,2026-01-03"]);
    let options = RunOptions {
        stop: Some(Stop::AfterQuarantine),
        ..RunOptions::default()
    };
    run_with(&p, options).await.unwrap_err();
    assert!(in_out(&p, "Ben") > 0);
    assert_eq!(run(&p).await, [(Some(1), 1)]);
    assert_eq!(in_out(&p, "Ben"), 0);
    assert_eq!(in_out(&p, "cleo"), 0);
    assert!(aside(&p).await.is_empty());
}

#[tokio::test]
async fn a_quarantine_that_does_not_say_is_emptied() {
    let p = project("", QUARANTINE);
    let table = "SELECT name, id AS number FROM customers";
    p.write("models/m.sql", table);
    source(&p, &[FIRST[0], "2,ben,false,2026-01-01"]);
    run(&p).await;
    std::fs::remove_file(p.path().join("out/m.parquet")).unwrap();
    // The file stays, as only its rows from the whole SELECT go.
    let file = p.path().join("out/.quarantine/m.parquet");
    let old = std::fs::read(&file).unwrap();
    p.write("models/m.sql", &format!("{KEY}{ERASE}{SELECT}"));
    source(&p, &FIRST);
    run(&p).await;
    std::fs::write(&file, old).unwrap();
    source(&p, &[ANN, MARK]);
    assert_eq!(run(&p).await, [(None, 0)]);
    assert!(aside(&p).await.is_empty());
}
