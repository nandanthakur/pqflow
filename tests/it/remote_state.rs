//! Run state and skipping on remote storage, against stores in this process:
//! an in-memory one (which supports conditional puts) and a local-directory
//! one (which does not, and fails when the directory cannot be listed or
//! written). No server and no environment variables. Unix only: it closes
//! directories with permission bits, and fails (rather than skips) when the
//! OS does not enforce them, as when run as root.

use crate::common::TempProject;
use datafusion::prelude::*;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{register_object_stores, use_store, Location, Scheme};
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::{self, State, StateFile, STATE_FILE};
use pqflow::internals::{gen, load_project};
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

/// A bucket name no other test in this process uses.
fn bucket() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    format!(
        "remote-state-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

fn memory() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

/// A store that cannot do conditional updates, and can be made to fail.
fn local_store(dir: &TempProject) -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap())
}

fn key(text: &str) -> ObjectPath {
    ObjectPath::from(text)
}

async fn upload(store: &Arc<dyn ObjectStore>, local: &Path, to: &str) {
    let bytes = std::fs::read(local).unwrap();
    store.put(&key(to), bytes.into()).await.unwrap();
}

/// customers (a CSV folder of parts) -> by_country -> summary; orders -> big_orders.
/// The sources are in `store`, as bucket `bucket`; the output goes to `output_dir`.
async fn setup(store: &Arc<dyn ObjectStore>, bucket: &str, output_dir: &str) -> TempProject {
    use_store(Scheme::S3, bucket, store.clone());
    let project = TempProject::new();
    gen::generate(project.path(), 30, 10).await.unwrap();
    put_customers(store, "part-0", 8).await;
    put_customers(store, "part-1", 4).await;
    upload(
        store,
        &project.path().join("data/orders.parquet"),
        "data/orders.parquet",
    )
    .await;
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{output_dir}\"\n[sources]\n\
             customers = {{ path = \"s3://{bucket}/data/customers\", format = \"csv\" }}\n\
             orders = \"s3://{bucket}/data/orders.parquet\"\n"
        ),
    );
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers GROUP BY country",
    );
    project.write("models/summary.sql", "SELECT SUM(n) AS n FROM by_country");
    project.write(
        "models/big_orders.sql",
        "SELECT * FROM orders WHERE amount > 100",
    );
    project
}

/// A project whose output is in the same store as its sources.
async fn remote_project(store: &Arc<dyn ObjectStore>) -> (TempProject, String) {
    let bucket = bucket();
    let project = setup(store, &bucket, &format!("s3://{bucket}/out")).await;
    (project, bucket)
}

fn skipping() -> RunOptions<'static> {
    RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    }
}

async fn try_run_with(
    project: &TempProject,
    options: &RunOptions<'_>,
) -> anyhow::Result<Vec<ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, options).await
}

/// The models a skipping run built, in run order; the rest were skipped.
async fn built(project: &TempProject) -> Vec<String> {
    names(&try_run_with(project, &skipping()).await.unwrap())
}

fn names(stats: &[ModelStats]) -> Vec<String> {
    stats.iter().map(|s| s.name.clone()).collect()
}

fn sorted(mut names: Vec<String>) -> Vec<String> {
    names.sort();
    names
}

/// Write `rows` customers as the CSV object `part` of the customers folder.
/// `part-1` orders its columns the other way round: a remote folder is only
/// readable when its files differ, so that it is read by header name.
async fn put_customers(store: &Arc<dyn ObjectStore>, part: &str, rows: usize) {
    let countries = ["SE", "NO", "DK", "FI"];
    let swapped = part == "part-1";
    let mut text = String::from(if swapped {
        "country,customer_id\n"
    } else {
        "customer_id,country\n"
    });
    for id in 0..rows {
        let country = countries[id % countries.len()];
        if swapped {
            text.push_str(&format!("{country},{id}\n"));
        } else {
            text.push_str(&format!("{id},{country}\n"));
        }
    }
    let path = key(&format!("data/customers/{part}.csv"));
    store.put(&path, text.into_bytes().into()).await.unwrap();
}

async fn listing(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<(String, u64, Option<String>)> {
    let mut found = Vec::new();
    let mut todo = vec![key(prefix)];
    while let Some(dir) = todo.pop() {
        let listing = store.list_with_delimiter(Some(&dir)).await.unwrap();
        found.extend(listing.objects.into_iter().map(
            |ObjectMeta {
                 location,
                 size,
                 e_tag,
                 ..
             }| (location.to_string(), size, e_tag),
        ));
        todo.extend(listing.common_prefixes);
    }
    found.sort();
    found
}

async fn state_text(store: &Arc<dyn ObjectStore>) -> String {
    let got = store.get(&key(&format!("out/{STATE_FILE}"))).await.unwrap();
    String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()
}

fn context_for(project: &TempProject, bucket: &str) -> (SessionContext, Location) {
    let ctx = SessionContext::new();
    let root = Location::parse(project.path(), &format!("s3://{bucket}/out")).unwrap();
    register_object_stores(&ctx, [&root]).unwrap();
    (ctx, root)
}

#[tokio::test]
async fn a_second_run_skips_every_model_and_writes_nothing() {
    let store = memory();
    let (project, _) = remote_project(&store).await;

    assert_eq!(
        sorted(built(&project).await),
        ["big_orders", "by_country", "summary"]
    );
    let before = listing(&store, "out").await;
    assert!(!before.is_empty());

    assert!(built(&project).await.is_empty());
    assert_eq!(listing(&store, "out").await, before);
}

#[tokio::test]
async fn changing_a_source_object_rebuilds_only_the_models_reading_it() {
    let store = memory();
    let (project, _) = remote_project(&store).await;
    built(&project).await;
    let orders = listing(&store, "out/big_orders.parquet").await;

    put_customers(&store, "part-0", 14).await;
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    assert_eq!(listing(&store, "out/big_orders.parquet").await, orders);

    assert!(built(&project).await.is_empty());
}

#[tokio::test]
async fn adding_and_removing_a_source_object_each_rebuild_the_readers() {
    let store = memory();
    let (project, _) = remote_project(&store).await;
    built(&project).await;

    put_customers(&store, "part-2", 4).await;
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    assert!(built(&project).await.is_empty());

    store
        .delete(&key("data/customers/part-2.csv"))
        .await
        .unwrap();
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    assert!(built(&project).await.is_empty());
}

#[tokio::test]
async fn a_rebuilt_remote_upstream_rebuilds_its_downstream() {
    let store = memory();
    let (project, _) = remote_project(&store).await;
    built(&project).await;

    // Same rows, so only the upstream's own definition changed.
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers GROUP BY country ORDER BY country",
    );
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    assert!(built(&project).await.is_empty());
}

#[tokio::test]
async fn a_local_output_dir_skips_models_reading_unchanged_remote_sources() {
    let store = memory();
    let bucket = bucket();
    let project = setup(&store, &bucket, "out").await;

    assert_eq!(
        sorted(built(&project).await),
        ["big_orders", "by_country", "summary"]
    );
    assert!(built(&project).await.is_empty());

    put_customers(&store, "part-0", 14).await;
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    assert!(built(&project).await.is_empty());
}

#[tokio::test]
async fn the_state_is_an_object_at_the_root_of_the_remote_output_dir() {
    let store = memory();
    let (project, bucket) = remote_project(&store).await;
    built(&project).await;

    let text = state_text(&store).await;
    assert!(text.contains("[models.by_country"), "{text}");
    let (ctx, root) = context_for(&project, &bucket);
    let (_, loaded) = StateFile::open(&ctx, &root, true).await.unwrap();
    let (_, dag) = load_project(project.path()).unwrap();
    for model in dag.models() {
        assert!(loaded.built_as_defined(model), "{}", model.name);
    }
    // The local output_dir has no state object, and a remote one no local file.
    assert!(!project.path().join("out").exists());
}

#[tokio::test]
async fn a_save_from_a_stale_version_fails_and_the_object_keeps_the_other_runs_content() {
    let store = memory();
    let (project, bucket) = remote_project(&store).await;
    built(&project).await;
    let (ctx, root) = context_for(&project, &bucket);

    // This handle read the state after the first run; a second run saves in between.
    let (mut stale, state) = StateFile::open(&ctx, &root, true).await.unwrap();
    put_customers(&store, "part-0", 14).await;
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    let second_run = state_text(&store).await;

    let err = stale.save(&ctx, &state).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(message.contains("two runs overlapped"), "{message}");
    assert!(message.contains(STATE_FILE), "{message}");
    assert_eq!(state_text(&store).await, second_run);
}

#[tokio::test]
async fn a_full_run_replaces_the_state_even_when_it_cannot_be_read() {
    let store = memory();
    let (project, _) = remote_project(&store).await;
    built(&project).await;
    store
        .put(&key(&format!("out/{STATE_FILE}")), "not = [toml".into())
        .await
        .unwrap();

    let err = try_run_with(&project, &skipping()).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains(STATE_FILE) && message.contains("--full"),
        "{message}"
    );

    let full = RunOptions {
        reset_state: true,
        ..skipping()
    };
    assert_eq!(try_run_with(&project, &full).await.unwrap().len(), 3);
    assert!(built(&project).await.is_empty());
}

#[tokio::test]
async fn a_failed_model_is_rebuilt_not_skipped() {
    let store = memory();
    let (project, bucket) = remote_project(&store).await;
    // Casting a country to INT fails at runtime, while the model is written.
    project.write(
        "models/by_country.sql",
        "SELECT CAST(country AS INT) AS n FROM customers",
    );
    project.write("models/summary.sql", "SELECT 1 AS one FROM orders LIMIT 1");

    for _ in 0..2 {
        let err = try_run_with(&project, &skipping()).await.unwrap_err();
        assert!(format!("{err:#}").contains("by_country"), "{err:#}");
    }
    let (ctx, root) = context_for(&project, &bucket);
    let (_, saved) = StateFile::open(&ctx, &root, true).await.unwrap();
    let (_, dag) = load_project(project.path()).unwrap();
    assert!(!saved.built_as_defined(dag.get("by_country").unwrap()));
}

#[tokio::test]
async fn keep_snapshots_on_a_remote_output_dir_is_still_refused() {
    let store = memory();
    let (project, bucket) = remote_project(&store).await;
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"s3://{bucket}/out\"\nkeep_snapshots = 1\n[sources]\n\
             customers = {{ path = \"s3://{bucket}/data/customers\", format = \"csv\" }}\n\
             orders = \"s3://{bucket}/data/orders.parquet\"\n"
        ),
    );
    let err = try_run_with(&project, &skipping()).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("local") && message.contains("s3://"),
        "{message}"
    );
    assert!(listing(&store, "out").await.is_empty());
}

/// Makes a directory unusable for the test and restores it on drop.
struct Locked<'a>(&'a Path, u32);

impl<'a> Locked<'a> {
    fn new(path: &'a Path, mode: u32) -> Self {
        let before = std::fs::metadata(path).unwrap().permissions().mode();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        Self(path, before)
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(self.1)).unwrap();
    }
}

#[tokio::test]
async fn a_source_that_cannot_be_listed_is_never_skipped() {
    let dir = TempProject::new();
    let store = local_store(&dir);
    let (project, bucket) = remote_project(&store).await;
    assert_eq!(
        sorted(built(&project).await),
        ["big_orders", "by_country", "summary"]
    );
    assert!(built(&project).await.is_empty());

    let (cfg, dag) = load_project(project.path()).unwrap();
    let model = dag.get("by_country").unwrap();
    let (ctx, _) = context_for(&project, &bucket);
    let source = Location::parse(project.path(), &format!("s3://{bucket}/data/customers")).unwrap();
    register_object_stores(&ctx, [&source]).unwrap();
    let good = state::measure(&ctx, project.path(), &cfg, &dag, model)
        .await
        .unwrap();
    let mut recorded = State::default();
    recorded.record(model, good.clone(), BTreeMap::new());
    assert!(recorded.is_up_to_date(model, &good));

    let customers = dir.path().join("data/customers");
    let _closed = Locked::new(&customers, 0o000);
    assert!(
        std::fs::read_dir(&customers).is_err(),
        "the OS does not enforce directory permissions here (running as root?), \
         so this test cannot make the listing fail"
    );
    let unlistable = state::measure(&ctx, project.path(), &cfg, &dag, model)
        .await
        .unwrap();
    // An error is not "no objects", and it never matches the earlier entry.
    assert!(!recorded.is_up_to_date(model, &unlistable));
    assert!(try_run_with(&project, &skipping()).await.is_err());
}

#[tokio::test]
async fn a_store_without_conditional_puts_warns_once_and_the_run_succeeds() {
    let dir = TempProject::new();
    let store = local_store(&dir);
    let (project, bucket) = remote_project(&store).await;

    assert_eq!(
        sorted(built(&project).await),
        ["big_orders", "by_country", "summary"]
    );
    assert!(dir.path().join("out").join(STATE_FILE).is_file());
    // Later saves are plain puts too: a change is recorded and then skipped.
    put_customers(&store, "part-0", 14).await;
    assert_eq!(built(&project).await, ["by_country", "summary"]);
    assert!(built(&project).await.is_empty());

    // The first save creates the object; the ones after it need an update,
    // which this store rejects, and only the first of those warns.
    let (ctx, root) = context_for(&project, &bucket);
    let (mut file, state) = StateFile::open(&ctx, &root, true).await.unwrap();
    assert!(!file.warned());
    for _ in 0..3 {
        file.save(&ctx, &state).await.unwrap();
    }
    assert!(file.warned());
}

#[tokio::test]
async fn another_put_error_fails_the_run_and_nothing_is_written() {
    let dir = TempProject::new();
    let store = local_store(&dir);
    let (project, bucket) = remote_project(&store).await;
    let _closed = Locked::new(dir.path(), 0o555);
    assert!(
        std::fs::create_dir(dir.path().join("probe")).is_err(),
        "the OS does not enforce directory permissions here (running as root?), \
         so this test cannot make the store refuse writes"
    );

    let err = try_run_with(&project, &skipping()).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(message.contains(STATE_FILE), "{message}");
    assert!(!dir.path().join("out").exists());

    let (ctx, root) = context_for(&project, &bucket);
    let (mut file, state) = StateFile::open(&ctx, &root, true).await.unwrap();
    assert!(file.save(&ctx, &state).await.is_err());
    assert!(!file.warned());
}

const REFRESH: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
    -- pqflow: partition_by=day\n\
    -- pqflow: refresh=[{ within = \"2 days\", every = \"run\" }, \
    { within = \"5 days\", every = \"7 days\" }]\n";

const DAY: i64 = 86_400;
const T0: i64 = 1_800_000_000;

/// One row per day of January 2026, 1 to 10; day `changed` has another amount.
async fn write_events(project: &TempProject, changed: Option<u32>) {
    let rows: Vec<String> = (1..=10)
        .map(|d| {
            let amount = if changed == Some(d) {
                format!("{}x", d * 10)
            } else {
                (d * 10).to_string()
            };
            format!("({d}, DATE '2026-01-{d:02}', '{amount}', TIMESTAMP '2026-01-{d:02} 00:00:00')")
        })
        .collect();
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {}) AS t(id, day, amount, ts)) TO '{}' STORED AS PARQUET",
        rows.join(", "),
        path.display()
    );
    SessionContext::new()
        .sql(&sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

async fn refresh_line(project: &TempProject, now: i64) -> String {
    let options = RunOptions {
        now: Some(now),
        ..RunOptions::default()
    };
    try_run_with(project, &options).await.unwrap()[0].line(0)
}

#[tokio::test]
async fn refresh_times_are_kept_in_the_remote_state() {
    let store = memory();
    let bucket = bucket();
    use_store(Scheme::S3, &bucket, store.clone());
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"s3://{bucket}/out\"\n[sources]\nevents = \"s3://{bucket}/data/events.parquet\"\n"
        ),
    );
    project.write(
        "models/events_clean.sql",
        &format!("{REFRESH}SELECT id, day, amount, ts FROM events"),
    );
    write_events(&project, None).await;
    upload(
        &store,
        &project.path().join("data/events.parquet"),
        "data/events.parquet",
    )
    .await;

    let line = refresh_line(&project, T0).await;
    assert!(
        line.contains("checked 10, rewrote 10, 0 unchanged"),
        "{line}"
    );

    // Less than the shortest tier later: only the every-run partitions are
    // looked at, and none is rewritten.
    let line = refresh_line(&project, T0 + 100).await;
    assert!(line.contains("checked 3, rewrote 0, 3 unchanged"), "{line}");

    // Day 6 is in the 7-day tier: not due after 3 days, due after 7.
    write_events(&project, Some(6)).await;
    upload(
        &store,
        &project.path().join("data/events.parquet"),
        "data/events.parquet",
    )
    .await;
    let line = refresh_line(&project, T0 + 3 * DAY).await;
    assert!(line.contains("checked 3, rewrote 0, 3 unchanged"), "{line}");
    let line = refresh_line(&project, T0 + 7 * DAY).await;
    assert!(line.contains("checked 6, rewrote 1, 5 unchanged"), "{line}");
}

/// A remote output forgets a model's entry before it builds, and `--full` forgets them
/// all; neither may lose what SQL the rows were written by.
#[tokio::test]
async fn changed_incremental_sql_warns_on_a_remote_output() {
    let store = memory();
    let (project, _) = remote_project(&store).await;
    let model = |columns: &str| {
        format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=order_ts\n\
             SELECT {columns}, order_ts FROM orders"
        )
    };
    let warned = async |options: &RunOptions<'_>| {
        let (cfg, dag) = load_project(project.path()).unwrap();
        let mut records = Vec::new();
        runner::run_recorded(
            project.path(),
            &cfg,
            &dag,
            options,
            &mut records,
            &mut Vec::new(),
        )
        .await
        .unwrap();
        let recent = records.into_iter().find(|r| r.name == "recent").unwrap();
        recent.warning.is_some()
    };
    let full = RunOptions {
        reset_state: true,
        ..RunOptions::default()
    };

    project.write("models/recent.sql", &model("amount"));
    assert!(!warned(&skipping()).await);
    project.write(
        "models/recent.sql",
        &model("CAST(amount * 2 AS DECIMAL(10, 2)) AS amount"),
    );
    assert!(warned(&skipping()).await);
    assert!(!warned(&skipping()).await);
    project.write(
        "models/recent.sql",
        &model("CAST(amount * 3 AS DECIMAL(10, 2)) AS amount"),
    );
    assert!(warned(&full).await);
    assert!(!warned(&full).await);
}
