//! How many requests a run makes to remote storage: listing an output and leaving a
//! skipped one alone must not cost more with more partitions, and neither must reading
//! another model. How many copies and deletes it makes at once, and how much it reads to
//! get a footer. Against an in-memory store that counts.

use crate::common::fake_store::FakeStore;
use crate::common::TempProject;
use datafusion::prelude::*;
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{register_object_stores, use_store, Location, Scheme};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{checks, load_project, Work};
use pqflow::Selector;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// `fct`, partitioned by day, with `days` partitions; `mart` reads it, `via` reads it
/// through a view.
struct Remote {
    project: TempProject,
    store: Arc<FakeStore>,
    bucket: String,
}

/// Ten events a day for `days` days, whose ids are 1, 2, 3, ... Of a file with one row the
/// footer would answer `SUM(id)`, and no run would read the rows.
async fn write_events(project: &TempProject, days: u32) {
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let sql = format!(
        "COPY (SELECT value AS id, \
         CAST(DATE '2026-01-01' + CAST((value - 1) / 10 AS INT) AS TIMESTAMP) AS ts \
         FROM range(1, {})) TO '{}' STORED AS PARQUET",
        days * 10 + 1,
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

impl Remote {
    async fn new(days: u32) -> Self {
        Self::on(FakeStore::default(), days).await
    }

    async fn on(store: FakeStore, days: u32) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("requests-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        let store = Arc::new(store);
        use_store(Scheme::S3, &bucket, store.clone());
        let project = TempProject::new();
        project.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"s3://{bucket}/out\"\n[sources]\nevents = \"data/events.parquet\"\n"
            ),
        );
        project.write(
            "models/fct.sql",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: partition_by=day\n-- pqflow: lookback=1 day\n\
             SELECT id, ts, CAST(ts AS DATE) AS day FROM events",
        );
        project.write("models/mart.sql", "SELECT SUM(id) AS s FROM fct");
        write_events(&project, days).await;
        Self {
            project,
            store,
            bucket,
        }
    }

    /// The models a run built, not counting views.
    async fn run(&self, selector: Option<&str>) -> Vec<String> {
        let loaded = load_project(self.project.path()).unwrap();
        let selected = selector.map(|s| {
            loaded
                .dag()
                .select(&s.parse::<Selector>().unwrap())
                .unwrap()
        });
        let options = RunOptions {
            selected: selected.as_ref(),
            skip_up_to_date: true,
            ..RunOptions::default()
        };
        let stats = runner::run_with(&Work::on(&loaded), &options)
            .await
            .unwrap();
        let tables = stats.into_iter().filter(|s| !s.view);
        tables.map(|s| s.name).collect()
    }

    /// The one number in the table `model`.
    async fn number(&self, model: &str) -> i64 {
        let ctx = SessionContext::new();
        let url = format!("s3://{}/out/{model}.parquet", self.bucket);
        let location = Location::parse(self.project.path(), &url).unwrap();
        register_object_stores(&ctx, [&location]).unwrap();
        let table = ctx.read_parquet(url, ParquetReadOptions::default());
        let batches = table.await.unwrap().collect().await.unwrap();
        let text = datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0);
        text.unwrap().parse().unwrap()
    }
}

/// The (lists, gets) of a run in which every model is up to date.
async fn requests_when_nothing_changed(days: u32) -> (u32, u32) {
    let remote = Remote::new(days).await;
    assert_eq!(remote.run(None).await, ["fct", "mart"]);
    remote.store.take();
    assert!(remote.run(None).await.is_empty());
    remote.store.take()
}

#[tokio::test]
async fn listing_an_output_takes_as_many_requests_with_more_partitions() {
    let few = requests_when_nothing_changed(3).await.0;
    let many = requests_when_nothing_changed(30).await.0;
    assert_eq!(few, many);
}

#[tokio::test]
async fn a_skipped_output_that_nothing_reads_is_not_opened() {
    let few = requests_when_nothing_changed(3).await.1;
    let many = requests_when_nothing_changed(30).await.1;
    assert_eq!(few, many);
}

#[tokio::test]
async fn an_unselected_output_that_nothing_reads_is_not_opened() {
    let remote = Remote::new(30).await;
    remote
        .project
        .write("models/other.sql", "SELECT COUNT(*) AS n FROM events");
    remote.run(None).await;
    remote.store.take();
    assert!(remote.run(Some("other")).await.is_empty());
    let gets = remote.store.take().1;
    assert!(gets < 30, "{gets} reads");
}

/// The requests of querying `tiny`, the same through a view, and testing it, next to a
/// `fct` of `days` partitions.
async fn requests_for_a_small_model(days: u32) -> [u32; 3] {
    let remote = Remote::new(days).await;
    let project = &remote.project;
    project.write("models/tiny.sql", "SELECT 1 AS id");
    let view = "-- pqflow: materialized=view\nSELECT id FROM tiny";
    project.write("models/v.sql", view);
    let toml = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    let toml = format!("{toml}[tests.v]\nid = [\"unique\"]\n");
    project.write("pqflow.toml", &toml);
    remote.run(None).await;
    remote.store.take_requests();
    let loaded = load_project(project.path()).unwrap();
    let work = Work::on(&loaded);
    let mut requests = [0; 3];
    for (i, table) in ["tiny", "v"].iter().enumerate() {
        let sql = format!("SELECT * FROM {table}");
        let rows = runner::query(&work, &sql).await.unwrap();
        rows.collect().await.unwrap();
        requests[i] = remote.store.take_requests();
    }
    let outcomes = checks::run(&work).await.unwrap();
    assert!(outcomes.iter().all(|o| o.passed()) && outcomes.len() == 1);
    requests[2] = remote.store.take_requests();
    requests
}

#[tokio::test]
async fn reading_a_model_takes_as_many_requests_with_more_partitions_in_another() {
    let few = requests_for_a_small_model(3).await;
    let many = requests_for_a_small_model(30).await;
    assert_eq!(few, many);
}

#[tokio::test]
async fn a_built_model_reads_a_skipped_one() {
    let remote = Remote::new(3).await;
    remote.run(None).await;
    remote
        .project
        .write("models/mart.sql", "SELECT SUM(id) * 10 AS s FROM fct");
    assert_eq!(remote.run(None).await, ["mart"]);
    assert_eq!(remote.number("mart").await, 4650);
}

#[tokio::test]
async fn a_built_model_reads_a_skipped_one_through_views() {
    let remote = Remote::new(3).await;
    let project = &remote.project;
    let view = "-- pqflow: materialized=view\n";
    project.write("models/v1.sql", &format!("{view}SELECT id FROM fct"));
    project.write("models/v2.sql", &format!("{view}SELECT id FROM v1"));
    project.write("models/via.sql", "SELECT SUM(id) AS s FROM v2");
    remote.run(None).await;
    project.write("models/via.sql", "SELECT SUM(id) * 10 AS s FROM v2");
    assert_eq!(remote.run(None).await, ["via"]);
    assert_eq!(remote.number("via").await, 4650);

    project.write("models/via.sql", "SELECT SUM(id) * 100 AS s FROM v2");
    assert_eq!(remote.run(Some("via")).await, ["via"]);
    assert_eq!(remote.number("via").await, 46500);
}

#[tokio::test]
async fn a_selected_model_reads_one_that_is_not_selected() {
    let remote = Remote::new(3).await;
    remote.run(None).await;
    remote
        .project
        .write("models/mart.sql", "SELECT SUM(id) * 10 AS s FROM fct");
    assert_eq!(remote.run(Some("mart")).await, ["mart"]);
    assert_eq!(remote.number("mart").await, 4650);
}

#[tokio::test]
async fn a_folder_is_listed_without_one_whose_name_starts_the_same() {
    let store = Arc::new(FakeStore::default());
    use_store(Scheme::S3, "requests-names", store.clone());
    for key in ["foo/a", "foo/deep/er/b", "foobar/c", "foo.parquet"] {
        store
            .put(&ObjectPath::from(key), b"x".to_vec().into())
            .await
            .unwrap();
    }
    let here = std::path::Path::new(".");
    let folder = Location::parse(here, "s3://requests-names/foo").unwrap();
    let ctx = SessionContext::new();
    register_object_stores(&ctx, [&folder]).unwrap();
    let files = folder.files(&ctx).await.unwrap();
    let mut found: Vec<String> = files.iter().map(ToString::to_string).collect();
    found.sort();
    assert_eq!(
        found,
        [
            "s3://requests-names/foo/a",
            "s3://requests-names/foo/deep/er/b"
        ]
    );
}

/// All the requests of a run after a day was added, then of one with nothing to do.
async fn requests_for_a_new_day(days: u32) -> (u32, u32) {
    let remote = Remote::new(days).await;
    remote.run(None).await;
    write_events(&remote.project, days + 1).await;
    remote.store.take_requests();
    assert_eq!(remote.run(None).await, ["fct", "mart"]);
    let new_day = remote.store.take_requests();
    assert!(remote.run(None).await.is_empty());
    (new_day, remote.store.take_requests())
}

/// The two reads are of the file's footer, when the output is opened, and of the rows `mart`
/// sums.
#[tokio::test]
async fn a_new_day_costs_at_most_two_reads_of_each_partition() {
    let (few, nothing_with_few) = requests_for_a_new_day(30).await;
    let (many, nothing_with_many) = requests_for_a_new_day(300).await;
    assert!(many - few <= 2 * 270, "{few} requests, then {many}");
    assert_eq!(nothing_with_few, nothing_with_many);
}

/// The deletes of the first build are of its staged files. The second one stops before it
/// gets to those, so its deletes are of the objects it replaces.
#[tokio::test]
async fn sixteen_objects_are_copied_or_deleted_at_a_time() {
    let remote = Remote::on(FakeStore::slow(Duration::from_millis(2)), 40).await;
    remote.run(Some("fct")).await;
    assert_eq!(remote.store.take_copies_at_once(), 16);
    assert_eq!(remote.store.take_deletes_at_once(), 16);

    let loaded = load_project(remote.project.path()).unwrap();
    let selected = loaded.dag().select(&"fct".parse().unwrap()).unwrap();
    let options = RunOptions {
        selected: Some(&selected),
        full_refresh: true,
        stop: Some(Stop::AfterDeletes(30)),
        ..RunOptions::default()
    };
    let stopped = runner::run_with(&Work::on(&loaded), &options).await;
    assert!(format!("{:#}", stopped.unwrap_err()).contains("stopped"));
    assert_eq!(remote.store.take_copies_at_once(), 16);
    assert_eq!(remote.store.take_deletes_at_once(), 16);
    let output = ObjectPath::from("out/fct");
    let left: Vec<_> = remote
        .store
        .list(Some(&output))
        .try_collect()
        .await
        .unwrap();
    assert_eq!(left.len(), 40 + 10);
}

/// What counting the rows of a remote source reads, which its footer is enough for.
struct FooterRead {
    file_size: u64,
    gets: u32,
    bytes: u64,
}

/// Builds a model that counts the 40,000 rows of a source in `bucket`, about 40 bytes each.
async fn count_a_source(bucket: &str, row_group_rows: u32) -> FooterRead {
    let store = Arc::new(FakeStore::default());
    use_store(Scheme::S3, bucket, store.clone());
    let project = TempProject::new();
    let local = project.path().join("events.parquet");
    let copy = format!(
        "COPY (SELECT value AS id, md5(CAST(value AS VARCHAR)) AS text FROM range(0, 40000)) \
         TO '{}' STORED AS PARQUET OPTIONS (max_row_group_size {row_group_rows})",
        local.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&copy).await.unwrap().collect().await.unwrap();
    let file = std::fs::read(&local).unwrap();
    let file_size = file.len() as u64;
    let key = ObjectPath::from("events.parquet");
    store.put(&key, file.into()).await.unwrap();

    project.write(
        "pqflow.toml",
        &format!("[sources]\nevents = \"s3://{bucket}/events.parquet\"\n"),
    );
    project.write("models/total.sql", "SELECT COUNT(*) AS n FROM events");
    let loaded = load_project(project.path()).unwrap();
    let options = RunOptions::default();
    let stats = runner::run_with(&Work::on(&loaded), &options).await;
    assert_eq!(stats.unwrap().len(), 1);
    let total = project.path().join("target/pqflow/total.parquet");
    let table = ctx.read_parquet(total.to_str().unwrap(), ParquetReadOptions::default());
    let batches = table.await.unwrap().collect().await.unwrap();
    let text = datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0);
    assert_eq!(text.unwrap(), "40000");
    FooterRead {
        file_size,
        gets: store.take().1,
        bytes: store.take_bytes(),
    }
}

#[tokio::test]
async fn a_footer_is_read_without_most_of_the_rows_before_it() {
    let read = count_a_source("requests-small-footer", 100_000).await;
    assert!(read.file_size > 512 * 1024, "{} bytes", read.file_size);
    assert_eq!(read.gets, 1);
    assert!(read.bytes <= 64 * 1024, "{} bytes read", read.bytes);
}

#[tokio::test]
async fn a_footer_larger_than_the_first_read_takes_two_more() {
    let read = count_a_source("requests-large-footer", 50).await;
    assert!(read.bytes > 64 * 1024, "{} bytes read", read.bytes);
    // The rest of the footer, then the page index before it.
    assert_eq!(read.gets, 3);
}
