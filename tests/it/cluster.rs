//! Models that run on a real Ballista cluster reading a real S3 server. Ignored
//! by default: `scripts/cluster-test.sh` says what they need and runs them.
//! The tests start and kill the schedulers and workers themselves.
#![cfg(feature = "cluster")]

use crate::common::TempProject;
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use datafusion::arrow::ipc::MetadataVersion;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::prelude::*;
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStoreExt;
use pqflow::internals::config::Config;
use pqflow::internals::location::{register_object_stores, Location};
use pqflow::internals::remote_output::object_name;
use pqflow::internals::report::ModelStats;
use pqflow::internals::runner::{context_with_models, query, run_with, RunOptions};
use pqflow::internals::{gen, load_project, Work};
use std::hash::{DefaultHasher, Hasher};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const BUCKET: &str = "PQFLOW_S3_TEST_BUCKET";

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name} (scripts/cluster-test.sh does)"))
}

/// One scheduler and its workers, killed on drop.
struct Cluster {
    scheduler: Child,
    port: u16,
    workers: Vec<Child>,
    dir: TempProject,
    started: u32,
    keys: (String, String),
}

impl Cluster {
    /// Two workers with their own S3 login, not pqflow's.
    fn start() -> Self {
        Self::with_keys(env("PQFLOW_WORKER_KEY"), env("PQFLOW_WORKER_SECRET"))
    }

    fn with_keys(key: String, secret: String) -> Self {
        let dir = TempProject::new();
        let port = free_port();
        let mut command = Command::new(env("BALLISTA_SCHEDULER"));
        command.args(["--bind-host", "127.0.0.1", "--bind-port", &port.to_string()]);
        // Notice a killed worker within seconds, not minutes.
        command.args(["--executor-timeout-seconds", "6"]);
        command.args(["--expire-dead-executor-interval-seconds", "1"]);
        let keys = (key, secret);
        let mut scheduler = spawn(command, &keys, &dir, "scheduler");
        assert!(wait_for(&mut scheduler, port), "the scheduler exited");
        let mut cluster = Self {
            scheduler,
            port,
            workers: Vec::new(),
            dir,
            started: 0,
            keys,
        };
        cluster.add_worker();
        cluster.add_worker();
        cluster
    }

    fn add_worker(&mut self) {
        self.started += 1;
        let name = format!("worker-{}", self.started);
        let work_dir = self.dir.path().join(&name);
        std::fs::create_dir_all(&work_dir).unwrap();
        // Another process can take a free port before the worker does, and the
        // worker then exits.
        for _ in 0..5 {
            if let Some(worker) = self.start_worker(&name, &work_dir) {
                self.workers.push(worker);
                return;
            }
        }
        let log = std::fs::read_to_string(self.dir.path().join(format!("{name}.log")));
        panic!("{name} exited five times: {}", log.unwrap());
    }

    /// `None` when the worker exits instead of opening its port.
    fn start_worker(&self, name: &str, work_dir: &Path) -> Option<Child> {
        let ports: Vec<String> = (0..3).map(|_| free_port().to_string()).collect();
        let mut command = Command::new(env("BALLISTA_EXECUTOR"));
        command.args(["--bind-host", "127.0.0.1", "--external-host", "127.0.0.1"]);
        command.args(["--scheduler-host", "127.0.0.1"]);
        command.args(["--scheduler-port", &self.port.to_string()]);
        command.args(["--bind-port", &ports[0], "--bind-grpc-port", &ports[1]]);
        command.args(["--bind-health-port", &ports[2], "--vcores", "2"]);
        command.args(["--executor-heartbeat-interval-seconds", "1"]);
        command.arg("--work-dir").arg(work_dir);
        let mut worker = spawn(command, &self.keys, &self.dir, name);
        wait_for(&mut worker, ports[0].parse().unwrap()).then_some(worker)
    }

    /// `kill -9` the oldest worker.
    fn kill_worker(&mut self) {
        let mut worker = self.workers.remove(0);
        worker.kill().unwrap();
        worker.wait().unwrap();
    }

    fn config(&self) -> String {
        format!("[cluster]\nscheduler = \"df://127.0.0.1:{}\"\n", self.port)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.workers.iter_mut().chain([&mut self.scheduler]) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn spawn(
    mut command: Command,
    (key, secret): &(String, String),
    dir: &TempProject,
    name: &str,
) -> Child {
    let log = std::fs::File::create(dir.path().join(format!("{name}.log"))).unwrap();
    command
        .env("AWS_ACCESS_KEY_ID", key)
        .env("AWS_SECRET_ACCESS_KEY", secret)
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap()
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Waits until `child` listens on `port`; false when it exits first.
fn wait_for(child: &mut Child, port: u16) -> bool {
    let started = Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        if child.try_wait().unwrap().is_some() {
            return false;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "port {port}");
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

/// A folder in the test bucket that no other test uses.
fn folder() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("cluster-{}-{nanos}-{n}", std::process::id())
}

async fn upload(folder: &str, key: &str, body: Vec<u8>) {
    let store = AmazonS3Builder::from_env()
        .with_bucket_name(env(BUCKET))
        .build()
        .unwrap();
    let key = ObjectPath::parse(format!("{folder}/{key}")).unwrap();
    store.put(&key, body.into()).await.unwrap();
}

async fn run(project: &TempProject) -> anyhow::Result<Vec<ModelStats>> {
    let loaded = load_project(project.path())?;
    let options = RunOptions {
        now: Some(1_767_225_600),
        skip_up_to_date: true,
        ..Default::default()
    };
    run_with(&Work::on(&loaded), &options).await
}

/// Every model of `expected` holds the same rows in `actual`.
async fn assert_same(actual: &TempProject, expected: &TempProject) {
    let loaded = load_project(actual.path()).unwrap();
    let ctx = context_with_models(&Work::on(&loaded)).await.unwrap();
    let loaded = load_project(expected.path()).unwrap();
    let local = context_with_models(&Work::on(&loaded)).await.unwrap();
    for model in loaded.dag().models() {
        let table = local.table_provider(model.name.as_str()).await.unwrap();
        let expected = format!("expected_{}", model.name);
        ctx.register_table(expected.as_str(), table).unwrap();
        assert_same_rows(&ctx, &model.name, &expected).await;
    }
}

async fn assert_same_rows(ctx: &SessionContext, a: &str, b: &str) {
    if summary(ctx, a).await != summary(ctx, b).await {
        // Slow with many rows. It accepts two types that hold the same values, which `summary` doesn't.
        assert_eq!(difference(ctx, a, b).await, 0, "{b}");
    }
}

/// How many rows a table has and the sum of their hashes, which doesn't depend on their order. A row that
/// is wrong, missing or there twice changes it.
async fn summary(ctx: &SessionContext, table: &str) -> (usize, u64) {
    let mut batches = (ctx.table(table).await.unwrap())
        .execute_stream()
        .await
        .unwrap();
    let fields = (batches.schema().fields().iter())
        .map(|field| SortField::new(field.data_type().clone()))
        .collect();
    let rows_of = RowConverter::new(fields).unwrap();
    let (mut count, mut sum) = (0, 0u64);
    while let Some(batch) = batches.next().await {
        let rows = rows_of.convert_columns(batch.unwrap().columns()).unwrap();
        count += rows.num_rows();
        for row in rows.iter() {
            let mut hasher = DefaultHasher::new();
            hasher.write(row.as_ref());
            sum = sum.wrapping_add(hasher.finish());
        }
    }
    assert!(count > 0, "{table} is empty");
    (count, sum)
}

async fn model_summary(project: &TempProject, model: &str) -> (usize, u64) {
    let loaded = load_project(project.path()).unwrap();
    let ctx = context_with_models(&Work::on(&loaded)).await.unwrap();
    summary(&ctx, model).await
}

/// Rows in one table and not the other, plus the difference in row counts,
/// which `EXCEPT` alone would miss for duplicates.
async fn difference(ctx: &SessionContext, a: &str, b: &str) -> usize {
    let rows = |sql: String| async move { ctx.sql(&sql).await.unwrap().count().await.unwrap() };
    let missing = rows(format!("SELECT * FROM {b} EXCEPT SELECT * FROM {a}")).await;
    let extra = rows(format!("SELECT * FROM {a} EXCEPT SELECT * FROM {b}")).await;
    let count = rows(format!("SELECT * FROM {a}")).await;
    assert!(count > 0, "{a} is empty");
    missing + extra + count.abs_diff(rows(format!("SELECT * FROM {b}")).await)
}

/// `[sources]` lines for files uploaded to `folder`.
fn sources(folder: &str, files: &[(&str, &str)]) -> String {
    let bucket = env(BUCKET);
    files
        .iter()
        .map(|(name, key)| format!("{name} = \"s3://{bucket}/{folder}/{key}\"\n"))
        .collect()
}

fn write_models(project: &TempProject, header: &str, models: &[(&str, &str)]) {
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), &format!("{header}{sql}"));
    }
}

#[tokio::test]
async fn the_comparison_notices_one_row() {
    let ctx = SessionContext::new();
    let table = |name: &str, rows: &str| {
        let sql = format!("CREATE TABLE {name} AS SELECT * FROM (VALUES {rows}) AS t(id, a, b)");
        let ctx = ctx.clone();
        async move { ctx.sql(&sql).await.unwrap().collect().await.unwrap() }
    };
    table("t", "(1, 'x', NULL), (2, 'y', 'z'), (3, 'y', 'z')").await;
    table("reordered", "(3, 'y', 'z'), (1, 'x', NULL), (2, 'y', 'z')").await;
    assert_eq!(summary(&ctx, "t").await, summary(&ctx, "reordered").await);
    assert_same_rows(&ctx, "t", "reordered").await;

    for (name, rows) in [
        ("wrong", "(1, 'x', NULL), (2, 'y', 'z'), (3, 'y', 'Z')"),
        ("missing", "(1, 'x', NULL), (2, 'y', 'z')"),
        (
            "doubled",
            "(1, 'x', NULL), (2, 'y', 'z'), (3, 'y', 'z'), (3, 'y', 'z')",
        ),
        (
            "doubled_for_another",
            "(1, 'x', NULL), (2, 'y', 'z'), (2, 'y', 'z')",
        ),
        ("null_moved", "(1, NULL, 'x'), (2, 'y', 'z'), (3, 'y', 'z')"),
        ("swapped", "(1, 'y', NULL), (2, 'x', 'z'), (3, 'y', 'z')"),
        (
            "empty_for_null",
            "(1, 'x', ''), (2, 'y', 'z'), (3, 'y', 'z')",
        ),
    ] {
        table(name, rows).await;
        assert_ne!(
            summary(&ctx, "t").await,
            summary(&ctx, name).await,
            "{name}"
        );
        assert_ne!(difference(&ctx, "t", name).await, 0, "{name}");
    }
}

const ALWAYS: &str = "-- pqflow: cluster=always\n";

#[tokio::test]
#[ignore]
async fn workers_read_s3_with_their_own_login_only() {
    let folder = folder();
    upload(&folder, "orders.csv", b"id,amount\n1,10\n2,20\n".to_vec()).await;
    let project = TempProject::new();
    let write = |cluster: &Cluster| {
        let sources = sources(&folder, &[("orders", "orders.csv")]);
        let config = cluster.config();
        project.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\n{sources}{config}"),
        );
    };
    write_models(&project, ALWAYS, &[("big", "SELECT * FROM orders")]);

    // pqflow itself has a working login; if it reached the workers, this would pass.
    let strangers = Cluster::with_keys("nobody".into(), "nothing-at-all".into());
    write(&strangers);
    let e = format!("{:#}", run(&project).await.unwrap_err());
    assert!(e.contains("the cluster could not finish the query"), "{e}");
    assert!(!e.contains(&env("AWS_SECRET_ACCESS_KEY")), "{e}");
    assert!(!project.path().join("out/big.parquet").exists());
    drop(strangers);

    let cluster = Cluster::start();
    write(&cluster);
    let stats = run(&project).await.unwrap();
    assert!(stats[0].cluster);
    assert_eq!(stats[0].rows_written, 2);
}

/// The workers compute all rows, and pqflow takes the bad ones out of what comes back.
#[tokio::test]
#[ignore]
async fn bad_rows_go_into_quarantine_here() {
    let folder = folder();
    upload(
        &folder,
        "orders.csv",
        b"id,amount\n1,10\n2,\n3,30\n".to_vec(),
    )
    .await;
    let cluster = Cluster::start();
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"s3://{}/{folder}/out\"\n[sources]\n{}\
             [tests.big]\namount = [{{ check = \"not_null\", severity = \"quarantine\" }}]\n{}",
            env(BUCKET),
            sources(&folder, &[("orders", "orders.csv")]),
            cluster.config()
        ),
    );
    write_models(
        &project,
        ALWAYS,
        &[
            ("big", "SELECT id, amount FROM orders"),
            ("total", "SELECT COUNT(*) AS n FROM big"),
        ],
    );
    let stats = run(&project).await.unwrap();
    assert!(stats.iter().all(|s| s.cluster), "{stats:?}");
    assert_eq!(stats[0].rows_written, 2);
    let loaded = load_project(project.path()).unwrap();
    let sql = "SELECT * FROM quarantine.big WHERE id = 2 AND quarantine_checks = 'amount not_null'";
    let bad = query(&Work::on(&loaded), sql).await.unwrap();
    assert_eq!(bad.count().await.unwrap(), 1);
    let total = query(&Work::on(&loaded), "SELECT * FROM total WHERE n = 2").await;
    assert_eq!(total.unwrap().count().await.unwrap(), 1);
}

#[tokio::test]
#[ignore]
async fn the_production_example_gives_the_same_rows() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/production");
    let (local, remote) = (TempProject::new(), TempProject::new());
    gen::generate(local.path(), 50_000, 500).await.unwrap();
    let folder = folder();
    for file in ["orders.parquet", "customers.parquet"] {
        let body = std::fs::read(local.path().join("data").join(file)).unwrap();
        upload(&folder, &format!("data/{file}"), body).await;
    }
    let config = std::fs::read_to_string(example.join("pqflow.toml")).unwrap();
    // Snapshots need a local output_dir.
    let config = config.replace("keep_snapshots = 2", "keep_snapshots = 0");
    local.write("pqflow.toml", &config);
    let cluster = Cluster::start();
    let base = format!("s3://{}/{folder}", env(BUCKET));
    let config = config
        .replace(
            "${PQFLOW_OUTPUT_DIR:-target/pqflow}",
            &format!("{base}/out"),
        )
        .replace("\"data/", &format!("\"{base}/data/"));
    remote.write("pqflow.toml", &format!("{config}\n{}", cluster.config()));
    for entry in std::fs::read_dir(example.join("models")).unwrap() {
        let path = entry.unwrap().path();
        let name = format!("models/{}", path.file_name().unwrap().to_str().unwrap());
        let sql = std::fs::read_to_string(&path).unwrap();
        local.write(&name, &sql);
        let header = if sql.contains("materialized=view") {
            ""
        } else {
            ALWAYS
        };
        remote.write(&name, &format!("{header}{sql}"));
    }

    run(&local).await.unwrap();
    let stats = run(&remote).await.unwrap();

    assert!(stats.iter().all(|s| s.view || s.cluster), "{stats:?}");
    assert!(stats.iter().any(|s| s.cluster));
    assert_same(&remote, &local).await;
}

/// The model's SQL is planned in a session of the cluster's, apart from pqflow's own.
#[tokio::test]
#[ignore]
async fn exact_decimals_gives_the_same_rows() {
    let folder = folder();
    upload(
        &folder,
        "orders.csv",
        b"id,amount\n1,2.50\n2,7.50\n".to_vec(),
    )
    .await;
    let cluster = Cluster::start();
    let project = TempProject::new();
    let sources = sources(&folder, &[("orders", "orders.csv")]);
    let config = cluster.config();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\nexact_decimals = true\n[sources]\n{sources}{config}"),
    );
    let gross = "SELECT id, CAST(amount AS DECIMAL(10, 2)) * 1.19 AS gross FROM orders";
    let view = format!("-- pqflow: materialized=view\n{gross}");
    write_models(&project, "", &[("local", gross), ("rates", &view)]);
    write_models(
        &project,
        ALWAYS,
        &[("big", gross), ("read", "SELECT * FROM rates")],
    );

    let stats = run(&project).await.unwrap();

    assert_eq!(stats.iter().filter(|s| s.cluster).count(), 2, "{stats:?}");
    let loaded = load_project(project.path()).unwrap();
    let ctx = context_with_models(&Work::on(&loaded)).await.unwrap();
    let expected = summary(&ctx, "local").await;
    assert_eq!(summary(&ctx, "big").await, expected);
    assert_eq!(summary(&ctx, "read").await, expected);
}

/// 40 days of orders; `changed` corrects recent ones and adds a day.
async fn write_orders(dir: &Path, changed: bool) -> Vec<u8> {
    let (days, bump) = if changed { (41, 1) } else { (40, 0) };
    let ctx = SessionContext::new();
    let file = dir.join("orders.parquet");
    let sql = format!(
        "COPY (SELECT value AS id, value * 3 + CASE WHEN value % {days} > 36 THEN {bump} ELSE 0 END
                 AS amount,
               DATE '2025-12-01' + CAST(value % {days} AS INT) AS day,
               to_timestamp_millis((1764547200 + (value % {days}) * 86400 + {bump}) * 1000) AS ts
         FROM generate_series(1, 4000)) TO '{}' STORED AS PARQUET",
        file.display()
    );
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    std::fs::read(file).unwrap()
}

#[tokio::test]
#[ignore]
async fn incremental_models_give_the_same_rows() {
    let models = [
        (
            "appended",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             SELECT id, amount, ts FROM orders",
        ),
        (
            "merged",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: unique_key=id\nSELECT id, amount, ts FROM orders",
        ),
        (
            "kept",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: unique_key=id\n-- pqflow: keep_history=true\n\
             SELECT id, amount, ts FROM orders",
        ),
        (
            "looked_back",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: partition_by=day\n-- pqflow: lookback=\"3 days\"\n\
             SELECT day, count(*) AS orders, sum(amount) AS amount, max(ts) AS ts \
             FROM orders GROUP BY day",
        ),
        (
            "refreshed",
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: partition_by=day\n\
             SELECT day, count(*) AS orders, sum(amount) AS amount, max(ts) AS ts \
             FROM orders GROUP BY day",
        ),
    ];
    let tiers = "[models.refreshed]\nrefresh = [{ within = \"3 days\", every = \"run\" }, \
                 { within = \"30 days\", every = \"7 days\" }]\n";
    let cluster = Cluster::start();
    let folder = folder();
    let (local, remote) = (TempProject::new(), TempProject::new());
    local.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\norders = \"orders.parquet\"\n{tiers}"),
    );
    remote.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"s3://{}/{folder}/out\"\n[sources]\n{}{tiers}{}",
            env(BUCKET),
            sources(&folder, &[("orders", "orders.parquet")]),
            cluster.config()
        ),
    );
    write_models(&local, "", &models);
    write_models(&remote, ALWAYS, &models);

    for changed in [false, true] {
        let orders = write_orders(local.path(), changed).await;
        upload(&folder, "orders.parquet", orders).await;
        let expected = run(&local).await.unwrap();
        let stats = run(&remote).await.unwrap();
        assert!(stats.iter().all(|s| s.cluster), "{stats:?}");
        for (stats, expected) in stats.iter().zip(&expected) {
            assert_eq!(stats.partitions, expected.partitions, "{}", stats.name);
            assert_eq!(stats.refresh, expected.refresh, "{}", stats.name);
        }
        assert_same(&remote, &local).await;
    }
}

/// A crash can leave objects behind that are not part of an output. pqflow
/// skips them by name, and so must the workers.
#[tokio::test]
#[ignore]
async fn workers_skip_objects_that_are_not_part_of_an_output() {
    let upstream = "SELECT id, amount, ts, CASE id % 3 WHEN 0 THEN 'a/b' WHEN 1 THEN 'c d' \
                    ELSE '50%' END AS kind FROM orders";
    let partitioned = format!("-- pqflow: partition_by=kind\n{upstream}");
    let appended =
        format!("-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n{upstream}");
    let models = [
        ("partitioned", partitioned.as_str()),
        ("appended", appended.as_str()),
        ("by_partition", "SELECT * FROM partitioned"),
        ("by_append", "SELECT * FROM appended"),
    ];
    let cluster = Cluster::start();
    let folder = folder();
    let (local, remote) = (TempProject::new(), TempProject::new());
    let orders = write_orders(local.path(), false).await;
    upload(&folder, "orders.parquet", orders).await;
    local.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\norders = \"orders.parquet\"\n",
    );
    let out = format!("s3://{}/{folder}/out", env(BUCKET));
    remote.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{out}\"\n[sources]\n{}{}",
            sources(&folder, &[("orders", "orders.parquet")]),
            cluster.config()
        ),
    );
    write_models(&local, "", &models);
    write_models(&remote, ALWAYS, &models);
    run(&local).await.unwrap();
    run(&remote).await.unwrap();

    let loaded = load_project(remote.path()).unwrap();
    let copies = copy_every_object(&remote, loaded.config()).await;
    assert!(copies >= 4, "{copies}");
    for name in ["by_partition", "by_append"] {
        let sql = models.iter().find(|(n, _)| *n == name).unwrap().1;
        // Changed, so the run rebuilds it and skips the model it reads.
        remote.write(
            &format!("models/{name}.sql"),
            &format!("{ALWAYS}{sql} WHERE true"),
        );
    }
    let stats = run(&remote).await.unwrap();
    assert_eq!(stats.len(), 2, "{stats:?}");
    assert_same(&remote, &local).await;
}

/// Copies every object of the directory outputs to a name an interrupted run
/// would have given it.
async fn copy_every_object(project: &TempProject, cfg: &Config) -> usize {
    let ctx = SessionContext::new();
    let root = Location::parse(project.path(), &cfg.output_dir).unwrap();
    register_object_stores(&ctx, [&root]).unwrap();
    let store = AmazonS3Builder::from_env()
        .with_bucket_name(env(BUCKET))
        .build()
        .unwrap();
    let mut copies = 0;
    for model in ["partitioned", "appended"] {
        for (_, meta) in root.join(model).object_metas(&ctx).await.unwrap() {
            let (directory, _) = meta.location.as_ref().rsplit_once('/').unwrap();
            let name = object_name("20200101T000000000000", copies);
            let copy = ObjectPath::parse(format!("{directory}/{name}")).unwrap();
            store.copy(&meta.location, &copy).await.unwrap();
            copies += 1;
        }
    }
    copies
}

/// Aligned to 8 bytes: DataFusion 56 cannot read the schema of a remote file
/// with the 64 bytes arrow-rs uses by default.
fn arrow_file() -> Vec<u8> {
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5).unwrap();
    let mut file = Vec::new();
    let mut writer = FileWriter::try_new_with_options(&mut file, &batch.schema(), options).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    file
}

#[tokio::test]
#[ignore]
async fn every_file_format_gives_the_same_rows() {
    let (local, remote) = (TempProject::new(), TempProject::new());
    let ctx = SessionContext::new();
    let folder = folder();
    let mut lists = [String::new(), String::new()];
    let mut models = Vec::new();
    for (name, format, extension) in [
        ("a_csv", "CSV", "csv"),
        ("a_json", "JSON", "json"),
        ("a_parquet", "PARQUET", "parquet"),
    ] {
        let key = format!("{name}.{extension}");
        let file = local.path().join(&key);
        let sql = format!(
            "COPY (SELECT value AS id, 'text ' || value AS label, value / 4.0 AS amount
             FROM generate_series(1, 1000)) TO '{}' STORED AS {format}",
            file.display()
        );
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        upload(&folder, &key, std::fs::read(&file).unwrap()).await;
        lists[0].push_str(&format!("{name} = \"{key}\"\n"));
        lists[1].push_str(&sources(&folder, &[(name, &key)]));
        models.push((format!("m_{name}"), format!("SELECT * FROM {name}")));
    }
    let key = "an_arrow.arrow";
    let body = arrow_file();
    std::fs::write(local.path().join(key), &body).unwrap();
    upload(&folder, key, body).await;
    lists[0].push_str(&format!("an_arrow = \"{key}\"\n"));
    lists[1].push_str(&sources(&folder, &[("an_arrow", key)]));
    models.push(("m_an_arrow".into(), "SELECT * FROM an_arrow".into()));
    // Files whose columns are in a different order are matched by name.
    std::fs::create_dir(local.path().join("mixed")).unwrap();
    for (key, body) in [
        ("mixed/a.csv", "id,label\n1,x\n2,y\n"),
        ("mixed/b.csv", "label,id,extra\nz,3,7\n"),
    ] {
        local.write(key, body);
        upload(&folder, key, body.into()).await;
    }
    lists[0].push_str("mixed = { path = \"mixed\", format = \"csv\" }\n");
    lists[1].push_str(&format!(
        "mixed = {{ path = \"s3://{}/{folder}/mixed\", format = \"csv\" }}\n",
        env(BUCKET)
    ));
    models.push(("m_mixed".into(), "SELECT * FROM mixed".into()));
    // Files with the same columns, so that the workers get one table over two folders.
    std::fs::create_dir_all(local.path().join("deep/x")).unwrap();
    for (key, body) in [
        ("deep/a.csv", "id,label\n1,x\n"),
        ("deep/x/a.csv", "id,label\n2,y\n"),
    ] {
        local.write(key, body);
        upload(&folder, key, body.into()).await;
    }
    lists[0].push_str("deep = { path = \"deep\", format = \"csv\" }\n");
    lists[1].push_str(&format!(
        "deep = {{ path = \"s3://{}/{folder}/deep\", format = \"csv\" }}\n",
        env(BUCKET)
    ));
    models.push(("m_deep".into(), "SELECT * FROM deep".into()));
    // Declared types and the names of the files reach the workers, for a folder and one file.
    std::fs::create_dir(local.path().join("typed")).unwrap();
    for (key, body) in [
        ("typed/a.csv", "id,code\n1,00123\n"),
        ("typed/b.csv", "id,code\n2,D-04567\n"),
    ] {
        local.write(key, body);
        upload(&folder, key, body.into()).await;
    }
    for (name, path) in [("typed", "typed"), ("typed_file", "typed/a.csv")] {
        let keys = "format = \"csv\", columns = { code = \"text\" }, file_name = \"file\"";
        let bucket = env(BUCKET);
        lists[0].push_str(&format!("{name} = {{ path = \"{path}\", {keys} }}\n"));
        lists[1].push_str(&format!(
            "{name} = {{ path = \"s3://{bucket}/{folder}/{path}\", {keys} }}\n"
        ));
        models.push((format!("m_{name}"), format!("SELECT * FROM {name}")));
    }
    // An array of more than 10 MB, which a worker must not split.
    let text = "x".repeat(60);
    let rows = (0..160_000).map(|id| format!("{{\"id\": {id}, \"text\": \"{text}\"}}"));
    let array = format!("[{}]", rows.collect::<Vec<_>>().join(","));
    local.write("array.json", &array);
    upload(&folder, "array.json", array.into()).await;
    lists[0].push_str("array = \"array.json\"\n");
    let bucket = env(BUCKET);
    lists[1].push_str(&format!("array = \"s3://{bucket}/{folder}/array.json\"\n"));
    let sql = "SELECT id % 10 AS id, count(*) AS n FROM array GROUP BY 1";
    models.push(("m_array".into(), sql.into()));

    let cluster = Cluster::start();
    let toml = |sources: &str| format!("output_dir = \"out\"\n[sources]\n{sources}");
    local.write("pqflow.toml", &toml(&lists[0]));
    remote.write("pqflow.toml", &(toml(&lists[1]) + &cluster.config()));
    for (name, sql) in &models {
        write_models(&local, "", &[(name, sql)]);
        write_models(&remote, ALWAYS, &[(name, sql)]);
    }
    run(&local).await.unwrap();
    let stats = run(&remote).await.unwrap();
    assert!(stats.iter().all(|s| s.cluster), "{stats:?}");
    assert_same(&remote, &local).await;
}

/// `scripts/cluster-test.sh` runs these two apart, as each takes minutes.
#[tokio::test]
#[ignore]
async fn a_worker_killed_early_never_leaves_a_wrong_output() {
    kill_workers_at(&[2, 20, 45]).await;
}

#[tokio::test]
#[ignore]
async fn a_worker_killed_late_never_leaves_a_wrong_output() {
    kill_workers_at(&[70, 90]).await;
}

/// Kills workers at these moments of a run that returns many rows, in percent of the time it takes. The
/// output must be exactly right or the one from before.
async fn kill_workers_at(moments: &[u32]) {
    let folder = folder();
    let (local, remote) = (TempProject::new(), TempProject::new());
    gen::generate(local.path(), 2_000_000, 20_000)
        .await
        .unwrap();
    for file in ["orders.parquet", "customers.parquet"] {
        let body = std::fs::read(local.path().join("data").join(file)).unwrap();
        upload(&folder, file, body).await;
    }
    let sql = "SELECT o.*, c.country, c.name FROM orders o JOIN customers c USING (customer_id)";
    local.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\norders = \"data/orders.parquet\"\n\
         customers = \"data/customers.parquet\"\n",
    );
    write_models(&local, "", &[("big", sql)]);
    run(&local).await.unwrap();

    let mut cluster = Cluster::start();
    let files = [
        ("orders", "orders.parquet"),
        ("customers", "customers.parquet"),
    ];
    remote.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n{}{}",
            sources(&folder, &files),
            cluster.config()
        ),
    );
    write_models(&remote, ALWAYS, &[("big", sql)]);
    let started = Instant::now();
    run(&remote).await.unwrap();
    let whole = started.elapsed();
    assert_same(&remote, &local).await;
    let expected = model_summary(&local, "big").await;

    let output = remote.path().join("out/big.parquet");
    let old = b"the output from before".to_vec();
    let (mut right, mut kept) = (0, 0);
    for &percent in moments {
        // Killing both workers loses the first attempt for certain; then one
        // of the second attempt's is killed too.
        for both in [false, true] {
            std::fs::write(&output, &old).unwrap();
            std::fs::remove_file(remote.path().join("out/.pqflow-state.toml")).unwrap();
            let delay = whole * percent / 100;
            let running = async { run(&remote).await };
            let killing = async {
                tokio::time::sleep(delay).await;
                cluster.kill_worker();
                if both {
                    cluster.kill_worker();
                    cluster.add_worker();
                    cluster.add_worker();
                    tokio::time::sleep(delay + Duration::from_secs(1)).await;
                    cluster.kill_worker();
                }
            };
            let (result, ()) = tokio::join!(running, killing);
            match &result {
                Ok(_) => {
                    if model_summary(&remote, "big").await != expected {
                        assert_same(&remote, &local).await;
                    }
                    right += 1;
                }
                Err(_) => {
                    assert_eq!(std::fs::read(&output).unwrap(), old, "at {percent}%");
                    std::fs::write(remote.path().join("out/.pqflow-state.toml"), "").unwrap();
                    kept += 1;
                }
            }
            let outcome = result.map_or_else(|e| format!("{e:#}"), |_| "right".into());
            println!("killed at {percent}%, both = {both}: {outcome}");
            while cluster.workers.len() < 2 {
                cluster.add_worker();
            }
        }
    }
    println!("{right} runs were right, {kept} kept the old output");
    assert!(right > 0);
}

/// The text and the times are converted when they are written, which must not lose the order.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_table_keeps_the_order_of_its_select() {
    let cluster = Cluster::start();
    let (folder, project) = (folder(), TempProject::new());
    let file = project.path().join("numbers.parquet");
    let sql = format!(
        "COPY (SELECT (value * 7919) % 100000 AS n FROM range(0, 100000)) TO '{}' STORED AS PARQUET",
        file.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    upload(&folder, "numbers.parquet", std::fs::read(file).unwrap()).await;
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"s3://{}/{folder}/out\"\n[sources]\n{}{}",
            env(BUCKET),
            sources(&folder, &[("numbers", "numbers.parquet")]),
            cluster.config()
        ),
    );
    let select = "SELECT n, arrow_cast(CAST(n AS VARCHAR), 'Utf8View') AS text, \
                  to_timestamp_seconds(n) AS at FROM numbers ORDER BY n";
    write_models(&project, ALWAYS, &[("sorted", select)]);
    let stats = run(&project).await.unwrap();
    assert!(stats[0].cluster, "{stats:?}");

    let loaded = load_project(project.path()).unwrap();
    let ctx = context_with_models(&Work::on(&loaded)).await.unwrap();
    // One reader takes the rows as the file has them.
    ctx.sql("SET datafusion.execution.target_partitions = 1")
        .await
        .unwrap();
    let rows = ctx.sql("SELECT n FROM sorted").await.unwrap();
    let written: Vec<i64> = rows
        .collect()
        .await
        .unwrap()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert!(written.iter().copied().eq(0..100_000), "not in order");
}
