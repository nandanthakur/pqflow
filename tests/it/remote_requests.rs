//! How many requests a run makes to remote storage: listing an output and leaving a
//! skipped one alone must not cost more with more partitions. Against an in-memory
//! store that counts.

use crate::common::{self, TempProject};
use datafusion::prelude::*;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use pqflow::location::{register_object_stores, use_store, Location, Scheme};
use pqflow::runner::{self, RunOptions};
use pqflow::{dag::Selector, load_project};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

type Answer<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// An in-memory store that counts the listings and the reads it is asked for.
#[derive(Debug, Default)]
struct Counting {
    inner: InMemory,
    lists: AtomicU32,
    gets: AtomicU32,
}

impl Counting {
    /// The (lists, gets) since the last call.
    fn take(&self) -> (u32, u32) {
        let take = |count: &AtomicU32| count.swap(0, Ordering::Relaxed);
        (take(&self.lists), take(&self.gets))
    }
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "counting")
    }
}

// Written out as `#[async_trait]` expands it: that crate is not a dependency.
impl ObjectStore for Counting {
    fn put_opts<'a, 'b, 'r>(
        &'a self,
        to: &'b ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> Answer<'r, PutResult>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        self.inner.put_opts(to, payload, options)
    }

    fn put_multipart_opts<'a, 'b, 'r>(
        &'a self,
        to: &'b ObjectPath,
        options: PutMultipartOptions,
    ) -> Answer<'r, Box<dyn MultipartUpload>>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        self.inner.put_multipart_opts(to, options)
    }

    fn get_opts<'a, 'b, 'r>(
        &'a self,
        from: &'b ObjectPath,
        options: GetOptions,
    ) -> Answer<'r, GetResult>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        if !options.head {
            self.gets.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get_opts(from, options)
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<ObjectPath>>,
    ) -> BoxStream<'static, Result<ObjectPath>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    fn list_with_delimiter<'a, 'b, 'r>(
        &'a self,
        prefix: Option<&'b ObjectPath>,
    ) -> Answer<'r, ListResult>
    where
        'a: 'r,
        'b: 'r,
        Self: 'r,
    {
        self.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_delimiter(prefix)
    }

    fn copy_opts<'a, 'b, 'c, 'r>(
        &'a self,
        from: &'b ObjectPath,
        to: &'c ObjectPath,
        options: CopyOptions,
    ) -> Answer<'r, ()>
    where
        'a: 'r,
        'b: 'r,
        'c: 'r,
        Self: 'r,
    {
        self.inner.copy_opts(from, to, options)
    }
}

/// `fct`, partitioned by day, with `days` partitions; `mart` reads it, `via` reads it
/// through a view.
struct Remote {
    project: TempProject,
    store: Arc<Counting>,
    bucket: String,
}

impl Remote {
    async fn new(days: u32) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("requests-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        let store = Arc::new(Counting::default());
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
        let rows: Vec<common::Row> = (1..=days).map(|d| (i64::from(d), d, "SE")).collect();
        common::write_events(&project, &rows).await;
        Self {
            project,
            store,
            bucket,
        }
    }

    /// The models a run built, not counting views.
    async fn run(&self, selector: Option<&str>) -> Vec<String> {
        let (cfg, dag) = load_project(self.project.path()).unwrap();
        let selected = selector.map(|s| dag.select(&s.parse::<Selector>().unwrap()).unwrap());
        let options = RunOptions {
            selected: selected.as_ref(),
            skip_up_to_date: true,
            ..RunOptions::default()
        };
        let stats = runner::run_with(self.project.path(), &cfg, &dag, &options)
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

#[tokio::test]
async fn a_built_model_reads_a_skipped_one() {
    let remote = Remote::new(3).await;
    remote.run(None).await;
    remote
        .project
        .write("models/mart.sql", "SELECT SUM(id) * 10 AS s FROM fct");
    assert_eq!(remote.run(None).await, ["mart"]);
    assert_eq!(remote.number("mart").await, 60);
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
    assert_eq!(remote.number("via").await, 60);

    project.write("models/via.sql", "SELECT SUM(id) * 100 AS s FROM v2");
    assert_eq!(remote.run(Some("via")).await, ["via"]);
    assert_eq!(remote.number("via").await, 600);
}

#[tokio::test]
async fn a_selected_model_reads_one_that_is_not_selected() {
    let remote = Remote::new(3).await;
    remote.run(None).await;
    remote
        .project
        .write("models/mart.sql", "SELECT SUM(id) * 10 AS s FROM fct");
    assert_eq!(remote.run(Some("mart")).await, ["mart"]);
    assert_eq!(remote.number("mart").await, 60);
}

#[tokio::test]
async fn a_folder_is_listed_without_one_whose_name_starts_the_same() {
    let store = Arc::new(Counting::default());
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
