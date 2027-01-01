//! Shared body of the emulator-backed object storage tests (`tests/it/gcs.rs`,
//! `tests/it/azure.rs`): a unique prefix in a pre-created bucket or container,
//! and the scenarios each cloud runs. The emulator setup creates the bucket;
//! the tests only write under their own prefix.

use crate::common::{arrow_file, ids, TempProject};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use pqflow::internals::checks::FreshnessStatus;
use pqflow::internals::event::Events;
use pqflow::internals::location::{register_object_stores, Location, Scheme};
use pqflow::internals::lock::{LockHeld, LOCK_FILE};
use pqflow::internals::remote_output::Stop;
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::{StateFile, STATE_FILE};
use pqflow::internals::{checks, gen, inspect, load_project, snapshot, Work};
use pqflow::Selector;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub struct Remote {
    scheme: Scheme,
    bucket: String,
    prefix: String,
    store: Arc<dyn ObjectStore>,
}

/// A key prefix no other test uses. Every test that writes to a shared bucket gets
/// it here: the clock ticks in microseconds, so tests that start together are only
/// kept apart by the counter, and a second counter would give the same numbers.
pub fn unique_prefix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "run-{}-{nanos}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

impl Remote {
    /// `bucket_var` names the environment variable holding the test bucket.
    pub fn new(
        scheme: Scheme,
        bucket_var: &str,
        store: impl Fn(&str) -> Arc<dyn ObjectStore>,
    ) -> Self {
        let bucket = std::env::var(bucket_var)
            .unwrap_or_else(|_| panic!("set {bucket_var} (the scripts/*-test.sh script does)"));
        let store = store(&bucket);
        Self {
            scheme,
            bucket,
            prefix: unique_prefix(),
            store,
        }
    }

    pub fn url(&self, key: &str) -> String {
        format!(
            "{}://{}/{}/{key}",
            self.scheme.as_str(),
            self.bucket,
            self.prefix
        )
    }

    fn key(&self, key: &str) -> ObjectPath {
        ObjectPath::from(format!("{}/{key}", self.prefix))
    }

    async fn upload(&self, local: &std::path::Path, key: &str) {
        let bytes = std::fs::read(local).unwrap();
        self.store.put(&self.key(key), bytes.into()).await.unwrap();
    }

    async fn upload_text(&self, text: &str, key: &str) {
        let bytes = text.as_bytes().to_vec();
        self.store.put(&self.key(key), bytes.into()).await.unwrap();
    }

    /// Every object under `key/` as (path relative to the prefix, size).
    async fn objects(&self, key: &str) -> Vec<(String, u64)> {
        let mut out = Vec::new();
        let mut todo = vec![self.key(key)];
        while let Some(dir) = todo.pop() {
            let listing = self.store.list_with_delimiter(Some(&dir)).await.unwrap();
            for meta in listing.objects {
                let rel = meta.location.as_ref()[self.prefix.len() + 1..].to_string();
                out.push((rel, meta.size));
            }
            todo.extend(listing.common_prefixes);
        }
        out.sort();
        out
    }

    /// Whether the server refuses an update made against an object version
    /// that has since been replaced (probed on an object of its own).
    async fn enforces_conditional_puts(&self) -> bool {
        let key = self.key("probe-conditional-put");
        self.store.put(&key, b"1".to_vec().into()).await.unwrap();
        let old = self.store.head(&key).await.unwrap();
        self.store.put(&key, b"2".to_vec().into()).await.unwrap();
        let options = PutOptions {
            mode: PutMode::Update(UpdateVersion {
                e_tag: old.e_tag,
                version: old.version,
            }),
            ..PutOptions::default()
        };
        match self
            .store
            .put_opts(&key, b"3".to_vec().into(), options)
            .await
        {
            Ok(_) => false,
            Err(object_store::Error::Precondition { .. }) => true,
            Err(e) => panic!("probing conditional puts: {e}"),
        }
    }

    async fn exists(&self, key: &str) -> bool {
        self.store.head(&self.key(key)).await.is_ok()
    }
}

/// 8 customers in 4 countries uploaded as the `customers` source, with the
/// output in the same bucket.
async fn project(remote: &Remote) -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    remote
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{}\"\n[sources]\ncustomers = \"{}\"\n\
             [tests.by_country]\n\
             country = [\"not_null\", {{ accepted_values = [\"SE\", \"NO\", \"DK\", \"FI\"] }}]\n",
            remote.url("out"),
            remote.url("data/customers.parquet"),
        ),
    );
    project.write("models/all_customers.sql", "SELECT * FROM customers");
    project.write(
        "models/by_country.sql",
        "-- pqflow: partition_by=country\nSELECT customer_id, country FROM all_customers",
    );
    project.write(
        "models/inc.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=customer_id\n\
         SELECT customer_id, country FROM customers",
    );
    project
}

async fn try_run(project: &TempProject, selector: Option<&str>) -> anyhow::Result<Vec<ModelStats>> {
    let loaded = load_project(project.path())?;
    let picked = selector.map(|s| {
        loaded
            .dag()
            .select(&s.parse::<Selector>().unwrap())
            .unwrap()
    });
    let options = RunOptions {
        selected: picked.as_ref(),
        ..RunOptions::default()
    };
    runner::run_with(&Work::on(&loaded), &options).await
}

/// A run with a remote source and output: a table, a partitioned and an
/// incremental model, then the column checks.
pub async fn runs_a_pipeline(remote: &Remote) {
    let project = project(remote).await;

    let stats = try_run(&project, None).await.unwrap();
    let names: Vec<&str> = stats.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["all_customers", "by_country", "inc"]);
    for s in &stats {
        assert_eq!(s.rows_written, 8, "{}", s.name);
        let scheme = format!("{}://", remote.scheme.as_str());
        assert!(s.location.starts_with(&scheme), "{}", s.location);
    }

    assert!(remote.exists("out/all_customers.parquet").await);
    assert!(!remote.objects("out/inc").await.is_empty());
    let by_country = remote.objects("out/by_country").await;
    for country in ["DK", "FI", "NO", "SE"] {
        let dir = format!("out/by_country/country={country}/");
        assert!(by_country.iter().any(|(k, _)| k.starts_with(&dir)), "{dir}");
    }
    let size: u64 = by_country.iter().map(|(_, s)| s).sum();
    let loaded = load_project(project.path()).unwrap();
    let report = inspect::inspect(&loaded, "by_country").await;
    let totals = report.unwrap().totals;
    assert_eq!((totals.bytes, totals.rows), (size, 8));
    assert_eq!(stats[1].bytes, size);

    let loaded = load_project(project.path()).unwrap();
    let outcomes = checks::run(&Work::on(&loaded)).await.unwrap();
    assert!(outcomes.iter().all(|o| o.passed()), "{outcomes:?}");
}

/// A model that fails while writing leaves its previous output in place.
pub async fn failed_model_keeps_its_output(remote: &Remote) {
    let project = project(remote).await;
    try_run(&project, None).await.unwrap();
    let table = remote.objects("out/all_customers.parquet").await;
    let partitions = remote.objects("out/by_country").await;

    // Casting a country to INT fails at runtime, after the write has started.
    project.write(
        "models/all_customers.sql",
        "SELECT customer_id, CAST(country AS INT) AS n FROM customers",
    );
    project.write(
        "models/by_country.sql",
        "-- pqflow: partition_by=country\nSELECT CAST(country AS INT) AS n, country FROM customers",
    );
    for model in ["all_customers", "by_country"] {
        let err = try_run(&project, Some(model)).await.unwrap_err();
        let err = format!("{err:#}");
        assert!(
            err.contains("writing model") && err.contains(model),
            "{err}"
        );
    }

    assert_eq!(remote.objects("out/all_customers.parquet").await, table);
    assert_eq!(remote.objects("out/by_country").await, partitions);
    assert!(remote
        .objects("out/.all_customers.staging")
        .await
        .is_empty());
    assert!(remote.objects("out/.by_country.staging").await.is_empty());
}

/// A source uploaded just now is fresh; one that is not there is missing.
pub async fn checks_freshness(remote: &Remote) {
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    remote
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    let config = |source: &str| {
        project.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"{}\"\n[sources]\n\
                 customers = {{ path = \"{}\", freshness = \"24h\" }}\n",
                remote.url("out"),
                remote.url(source),
            ),
        );
    };

    config("data/customers.parquet");
    let loaded = load_project(project.path()).unwrap();
    let outcomes = checks::run_freshness(&loaded, SystemTime::now())
        .await
        .unwrap();
    assert!(matches!(outcomes[0].status, FreshnessStatus::Fresh(_)));
    assert_eq!(
        checks::freshness_lines(&outcomes).join("\n"),
        "✓ freshness  customers  age 0h, limit 24h"
    );

    config("raw/customers");
    let loaded = load_project(project.path()).unwrap();
    let outcomes = checks::run_freshness(&loaded, SystemTime::now())
        .await
        .unwrap();
    assert!(matches!(outcomes[0].status, FreshnessStatus::Missing(_)));
    assert!(checks::freshness_lines(&outcomes)
        .join("\n")
        .contains("missing at"));
}

/// A CSV folder whose files order their columns differently is read by
/// header name, not by position.
pub async fn reads_csv_columns_by_name(remote: &Remote) {
    remote
        .upload_text("id,amount,qty\n1,10,1\n", "data/sales/v1.csv")
        .await;
    remote
        .upload_text("id,qty,amount\n2,5,20\n", "data/sales/v2.csv")
        .await;
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nsales = {{ path = \"{}\", format = \"csv\" }}\n",
            remote.url("data/sales"),
        ),
    );
    project.write("models/m.sql", "SELECT id, amount, qty FROM sales");
    try_run(&project, None).await.unwrap();

    let ctx = datafusion::prelude::SessionContext::new();
    let out = project.path().join("out/m.parquet");
    ctx.register_parquet(
        "m",
        out.to_str().unwrap(),
        datafusion::prelude::ParquetReadOptions::default(),
    )
    .await
    .unwrap();
    let batches = ctx
        .sql("SELECT id, amount, qty FROM m ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|i| {
                (0..3)
                    .map(|c| {
                        datafusion::arrow::util::display::array_value_to_string(b.column(c), i)
                            .unwrap()
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            })
        })
        .collect();
    assert_eq!(rows, ["1,10,1", "2,20,5"]);
}

/// Arrow files padded the way arrow-rs writes them: a small one, one big enough
/// for DataFusion to split (over 10 MB), and a folder.
pub async fn reads_arrow_sources(remote: &Remote) {
    for (key, rows) in [
        ("data/small.arrow", 1..4),
        ("data/big.arrow", 0..400_000),
        ("data/folder/a.arrow", 1..3),
        ("data/folder/b.arrow", 3..5),
    ] {
        let body = arrow_file(64, rows);
        remote
            .store
            .put(&remote.key(key), body.into())
            .await
            .unwrap();
    }
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nsmall = \"{}\"\nbig = \"{}\"\n\
             folder = {{ path = \"{}\", format = \"arrow\" }}\n",
            remote.url("data/small.arrow"),
            remote.url("data/big.arrow"),
            remote.url("data/folder"),
        ),
    );
    for name in ["small", "big", "folder"] {
        project.write(
            &format!("models/m_{name}.sql"),
            &format!("SELECT * FROM {name}"),
        );
    }
    try_run(&project, None).await.unwrap();
    for (name, expected) in [("small", 1..4), ("big", 0..400_000), ("folder", 1..5)] {
        let out = project.path().join(format!("out/m_{name}.parquet"));
        assert_eq!(ids(&out).await, expected.collect::<Vec<_>>(), "{name}");
    }
}

/// The models a skipping run built, in run order; the rest were skipped.
async fn built(project: &TempProject) -> Vec<String> {
    let loaded = load_project(project.path()).unwrap();
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let stats = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    stats.into_iter().map(|s| s.name).collect()
}

const ALL: [&str; 3] = ["all_customers", "by_country", "inc"];

/// A second run with unchanged objects skips every model and keeps the state
/// object at the root of the output.
pub async fn skips_unchanged_models(remote: &Remote) {
    let project = project(remote).await;
    assert_eq!(built(&project).await, ALL);
    assert!(remote.exists(&format!("out/{STATE_FILE}")).await);
    let before = remote.objects("out").await;

    assert!(built(&project).await.is_empty());
    assert_eq!(remote.objects("out").await, before);
}

/// A run that dies while it replaces a partitioned output leaves readers the
/// old rows or the new ones, and the next run cleans up after it.
pub async fn replaces_a_directory_output_all_at_once(remote: &Remote) {
    let project = project(remote).await;
    try_run(&project, None).await.unwrap();
    let loaded = load_project(project.path()).unwrap();
    let rows = || async {
        let report = inspect::inspect(&loaded, "by_country").await;
        report.unwrap().totals.rows
    };
    // Twice the rows, so old and new differ; then back, for the next stop.
    let all = std::fs::read_to_string(project.path().join("models/by_country.sql")).unwrap();
    let doubled = format!("{all} UNION ALL SELECT customer_id, country FROM all_customers");
    for (stop, seen) in [
        (Stop::AfterUpload, 8),
        (Stop::AfterStateSave, 16),
        (Stop::AfterDeletes(2), 16),
    ] {
        project.write("models/by_country.sql", &doubled);
        let loaded = load_project(project.path()).unwrap();
        let options = RunOptions {
            stop: Some(stop),
            ..RunOptions::default()
        };
        let stopped = runner::run_with(&Work::on(&loaded), &options).await;
        assert!(stopped.is_err());
        assert_eq!(rows().await, seen, "{stop:?}");

        project.write("models/by_country.sql", &all);
        try_run(&project, None).await.unwrap();
        assert_eq!(rows().await, 8, "{stop:?}");
        assert_eq!(remote.objects("out/by_country").await.len(), 4, "{stop:?}");
    }
}

/// A replaced output, a file and a folder, is copied into a snapshot and comes back from it.
pub async fn rolls_back(remote: &Remote) {
    let project = project(remote).await;
    let config = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    project.write("pqflow.toml", &format!("keep_snapshots = 1\n{config}"));
    let rows = |model: &'static str| {
        let loaded = load_project(project.path()).unwrap();
        async move { inspect::inspect(&loaded, model).await.unwrap().totals.rows }
    };
    try_run(&project, None).await.unwrap();
    project.write(
        "models/all_customers.sql",
        "SELECT * FROM customers UNION ALL SELECT * FROM customers",
    );
    try_run(&project, None).await.unwrap();
    for model in ["all_customers", "by_country"] {
        assert_eq!(rows(model).await, 16, "{model}");
        for expected in [8, 16, 8] {
            let loaded = load_project(project.path()).unwrap();
            snapshot::rollback(&loaded, model, &Events::default())
                .await
                .unwrap();
            assert_eq!(rows(model).await, expected, "{model}");
        }
    }
    assert_eq!(remote.objects("out/by_country").await.len(), 4);
}

/// An output, a file and a folder, gets another name with its snapshots, also when the rename
/// was killed after it had moved an object.
pub async fn renames(remote: &Remote) {
    let project = project(remote).await;
    let config = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    project.write("pqflow.toml", &format!("keep_snapshots = 1\n{config}"));
    let by_country = |from: &str| {
        format!("-- pqflow: partition_by=country\nSELECT customer_id, country FROM {from}")
    };
    let double = "(SELECT * FROM customers UNION ALL SELECT * FROM customers)";
    for from in ["customers", double] {
        project.write("models/old_file.sql", &format!("SELECT * FROM {from}"));
        project.write("models/old_folder.sql", &by_country(from));
        try_run(&project, None).await.unwrap();
    }
    for kind in ["file", "folder"] {
        let models = project.path().join("models");
        let path = |name: &str| models.join(format!("{name}_{kind}.sql"));
        std::fs::rename(path("old"), path("new")).unwrap();
    }
    let rename = async |kind: &str| {
        let project = pqflow::Project::load(project.path()).unwrap();
        let (from, to) = (format!("old_{kind}"), format!("new_{kind}"));
        project.rename(&from, &to, false).await
    };
    rename("file").await.unwrap();

    let state = remote.key(&format!("out/{STATE_FILE}"));
    let saved = remote.store.get(&state).await.unwrap();
    let saved = String::from_utf8(saved.bytes().await.unwrap().to_vec()).unwrap();
    let begun = format!("{saved}\n[renaming]\nfrom = \"old_folder\"\nto = \"new_folder\"\n");
    remote
        .store
        .put(&state, begun.into_bytes().into())
        .await
        .unwrap();
    let (moved, _) = remote.objects("out/old_folder").await.swap_remove(0);
    let (old, new) = (
        remote.key(&moved),
        moved.replace("old_folder", "new_folder"),
    );
    remote.store.copy(&old, &remote.key(&new)).await.unwrap();
    remote.store.delete(&old).await.unwrap();
    let refused = try_run(&project, None).await.unwrap_err();
    assert!(
        format!("{refused:#}").contains("`pqflow rename old_folder new_folder`"),
        "{refused:#}"
    );
    rename("folder").await.unwrap();

    assert!(built(&project).await.is_empty(), "nothing has changed");
    let left = remote.objects("out").await;
    assert!(
        left.iter().all(|(path, _)| !path.contains("old_")),
        "{left:?}"
    );
    for model in ["new_file", "new_folder"] {
        for expected in [16, 8] {
            let loaded = load_project(project.path()).unwrap();
            let rows = inspect::inspect(&loaded, model).await.unwrap().totals.rows;
            assert_eq!(rows, expected, "{model}");
            let events = Events::default();
            snapshot::rollback(&loaded, model, &events).await.unwrap();
        }
    }
}

/// A deleted model's objects are listed, with one that pqflow doesn't know, and only its own go.
pub async fn cleans(remote: &Remote) {
    let project = project(remote).await;
    let config = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    project.write("pqflow.toml", &format!("keep_snapshots = 1\n{config}"));
    let double = "(SELECT * FROM customers UNION ALL SELECT * FROM customers)";
    for from in ["customers", double] {
        project.write("models/old_file.sql", &format!("SELECT * FROM {from}"));
        project.write(
            "models/old_folder.sql",
            &format!("-- pqflow: partition_by=country\nSELECT customer_id, country FROM {from}"),
        );
        try_run(&project, None).await.unwrap();
    }
    for name in ["old_file", "old_folder"] {
        std::fs::remove_file(project.path().join(format!("models/{name}.sql"))).unwrap();
    }
    remote.upload_text("not ours", "out/stray/a.parquet").await;
    let others = async || {
        let objects = remote.objects("out").await.into_iter();
        let objects = objects.filter(|(path, _)| !path.contains("old_"));
        objects
            .filter(|(path, _)| !path.ends_with(STATE_FILE))
            .collect::<Vec<_>>()
    };
    let before = others().await;
    let loaded = pqflow::Project::load(project.path()).unwrap();

    let found = loaded.leftovers().await.unwrap().found;
    let places: Vec<&str> = found.iter().map(|left| left.at.as_str()).collect();
    let expected = [
        "old_file.parquet",
        ".snapshots/old_file/",
        "old_folder/",
        ".snapshots/old_folder/",
        "stray/",
    ];
    assert_eq!(places, expected);
    let left = loaded.clean(false).await.unwrap().found;
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(left[0].at == "stray/" && left[0].kept.is_some(), "{left:?}");
    assert_eq!(others().await, before);
    let all = remote.objects("out").await;
    assert!(
        all.iter().all(|(path, _)| !path.contains("old_")),
        "{all:?}"
    );
    assert!(built(&project).await.is_empty(), "nothing has changed");
}

/// Uploading different content to a source object's path rebuilds its readers.
pub async fn rebuilds_after_a_source_object_changes(remote: &Remote) {
    let project = project(remote).await;
    assert_eq!(built(&project).await, ALL);

    gen::generate(project.path(), 10, 11).await.unwrap();
    remote
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    assert_eq!(built(&project).await, ALL);
    assert!(built(&project).await.is_empty());
}

/// Adding an object under a source folder, and deleting it again, each
/// rebuild the models that read the folder.
pub async fn rebuilds_after_a_source_object_is_added_or_removed(remote: &Remote) {
    // The files order their columns differently, which is what makes a remote
    // CSV folder readable (it is then read by header name).
    remote
        .upload_text("id,amount,qty\n1,10,1\n", "data/sales/v1.csv")
        .await;
    remote
        .upload_text("id,qty,amount\n2,5,20\n", "data/sales/v2.csv")
        .await;
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{}\"\n[sources]\nsales = {{ path = \"{}\", format = \"csv\" }}\n",
            remote.url("out"),
            remote.url("data/sales"),
        ),
    );
    project.write("models/m.sql", "SELECT id, amount, qty FROM sales");
    assert_eq!(built(&project).await, ["m"]);
    assert!(built(&project).await.is_empty());

    remote
        .upload_text("id,amount,qty\n3,30,3\n", "data/sales/v3.csv")
        .await;
    assert_eq!(built(&project).await, ["m"]);
    assert!(built(&project).await.is_empty());

    remote.upload_text("not read", "data/sales/notes.txt").await;
    assert!(built(&project).await.is_empty());

    remote
        .store
        .delete(&remote.key("data/sales/v3.csv"))
        .await
        .unwrap();
    assert_eq!(built(&project).await, ["m"]);
    assert!(built(&project).await.is_empty());
}

/// With `remote_lock`, a run renews and frees the lock with the store's own versions, and
/// one that finds it held changes nothing.
pub async fn locks_the_output(remote: &Remote) {
    let project = project(remote).await;
    let config = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    project.write("pqflow.toml", &format!("remote_lock = true\n{config}"));
    match try_run(&project, None).await {
        Ok(stats) => assert_eq!(stats.len(), ALL.len()),
        // See `detects_overlapping_runs`.
        Err(e) if remote.scheme == Scheme::Gcs => {
            let error = format!("{e:#}");
            assert!(error.contains("remote_lock needs a store"), "{error}");
            eprintln!("note: this GCS server names no generation; the lock is not tested");
            return;
        }
        Err(e) => panic!("{e:#}"),
    }
    assert!(built(&project).await.is_empty());

    let lock = remote.key(&format!("out/{LOCK_FILE}"));
    let text = remote.store.get(&lock).await.unwrap().bytes().await;
    assert!(text.unwrap().starts_with(b"free "));
    let held = "held 00000000deadbeef 1\n";
    remote.store.put(&lock, held.into()).await.unwrap();
    let state = remote.key(&format!("out/{STATE_FILE}"));
    let before = remote.store.head(&state).await.unwrap().e_tag;
    let error = try_run(&project, None).await.unwrap_err();
    assert!(error.downcast_ref::<LockHeld>().is_some(), "{error:#}");
    assert_eq!(remote.store.head(&state).await.unwrap().e_tag, before);
}

/// A save from a version another run has replaced fails, and the object keeps
/// the other run's content.
pub async fn detects_overlapping_runs(remote: &Remote) {
    let project = project(remote).await;
    assert_eq!(built(&project).await, ALL);

    let loaded = load_project(project.path()).unwrap();
    let root = Location::parse(project.path(), &loaded.config().output_dir).unwrap();
    let ctx = datafusion::prelude::SessionContext::new();
    register_object_stores(&ctx, [&root]).unwrap();
    let (mut stale, state) = StateFile::open(&ctx, &root, true).await.unwrap();
    if !stale.conditional() {
        // Google Cloud Storage conditions an update on the object's generation.
        // A server that sends none (fake-gcs-server may not) leaves nothing to
        // condition on, so pqflow warns and saves with a plain put, and overlap
        // detection cannot be tested here. S3 and Azure must always detect it.
        assert_eq!(
            remote.scheme,
            Scheme::Gcs,
            "{} gave no version to condition a save on",
            remote.scheme.label()
        );
        eprintln!("note: this GCS server names no generation; overlap detection is not tested");
        stale.save(&ctx, &state).await.unwrap();
        assert!(stale.warned());
        return;
    }

    gen::generate(project.path(), 10, 11).await.unwrap();
    remote
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    assert_eq!(built(&project).await, ALL);
    let key = remote.key(&format!("out/{STATE_FILE}"));
    let second_run = remote.store.get(&key).await.unwrap().bytes().await.unwrap();

    match stale.save(&ctx, &state).await {
        Err(err) => {
            let message = format!("{err:#}");
            assert!(message.contains("two runs overlapped"), "{message}");
            assert!(message.contains(STATE_FILE), "{message}");
            let after = remote.store.get(&key).await.unwrap().bytes().await.unwrap();
            assert_eq!(after, second_run);
        }
        Ok(()) => {
            // The save went through over a changed object. Only a server that
            // ignores the precondition itself can excuse that, and only
            // Google's emulator is allowed to be one; S3 and Azure must detect.
            assert_eq!(
                remote.scheme,
                Scheme::Gcs,
                "{} accepted a stale save",
                remote.scheme.label()
            );
            assert!(
                !remote.enforces_conditional_puts().await,
                "the server enforces conditional puts, but the stale save was accepted"
            );
            eprintln!(
                "note: this GCS server ignores the generation precondition; \
                 overlap detection is not tested"
            );
        }
    }
}

/// A model published to an object that nothing else in the project is near, twice: the second
/// one, which has other rows, replaces the first.
pub async fn publishes_a_file(remote: &Remote) {
    let project = TempProject::new();
    std::fs::create_dir_all(project.path().join("data")).unwrap();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n\
             [models.m]\npublish = {{ type = \"file\", path = \"{}\" }}\n",
            remote.url("exports/daily report.csv"),
        ),
    );
    project.write("models/m.sql", "SELECT * FROM t ORDER BY id");
    for rows in ["id,n\n1,10\n2,20\n", "id,n\n3,30\n"] {
        project.write("data/t.csv", rows);
        try_run(&project, None).await.unwrap();
        let key = remote.key("exports/daily report.csv");
        let object = remote.store.get(&key).await.unwrap();
        assert_eq!(object.bytes().await.unwrap(), rows);
        assert_eq!(remote.objects("exports").await.len(), 1);
    }
}

/// A table that gets another layout and a new column leaves its readers as they are, which
/// compares a folder of objects with a staged one.
pub async fn skips_readers(remote: &Remote) {
    let project = project(remote).await;
    let lines = "SELECT customer_id, country FROM customers";
    let by_country = "-- pqflow: partition_by=country\n";
    project.write("models/lines.sql", &format!("{by_country}{lines}"));
    project.write("models/n.sql", "SELECT count(customer_id) AS n FROM lines");
    project.write("models/every.sql", "SELECT * FROM lines");
    let rebuilt = async || {
        let mut names = built(&project).await;
        names.sort();
        names
    };
    try_run(&project, None).await.unwrap();

    let more = lines.replace("country FROM", "country, 1 AS one FROM");
    project.write("models/lines.sql", &format!("{by_country}{more}"));
    assert_eq!(rebuilt().await, ["every", "lines"]);
    let sorted = format!("-- pqflow: sort_by=customer_id\n{by_country}");
    project.write("models/lines.sql", &format!("{sorted}{more}"));
    assert_eq!(rebuilt().await, ["lines"]);
    // A file instead of a folder isn't compared.
    project.write("models/lines.sql", &more);
    assert_eq!(rebuilt().await, ["every", "lines", "n"]);
    project.write("models/lines.sql", &more.replace("1 AS", "2 AS"));
    assert_eq!(rebuilt().await, ["every", "lines"]);
    project.write("models/lines.sql", &format!("{more} UNION ALL {more}"));
    assert_eq!(rebuilt().await, ["every", "lines", "n"]);
    assert!(built(&project).await.is_empty());
}
