//! S3 integration tests against MinIO. They need a running server, so they
//! are ignored by default: `docker compose up -d`, then `scripts/s3-test.sh`.

use crate::common::fake_store::FakeStore;
use crate::common::{remote, TempProject};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::prelude::SessionContext;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use pqflow::internals::location::{Location, Scheme};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{checks, dag::Selector, gen, inspect, load_project};
use std::collections::HashSet;
use std::sync::{Arc, Barrier};
use std::time::SystemTime;

/// A unique key prefix in the test bucket, plus a client for checking it.
struct Bucket {
    name: String,
    prefix: String,
    store: AmazonS3,
}

impl Bucket {
    fn new() -> Self {
        let name = std::env::var("PQFLOW_S3_TEST_BUCKET")
            .expect("set PQFLOW_S3_TEST_BUCKET (scripts/s3-test.sh does)");
        let store = AmazonS3Builder::from_env()
            .with_bucket_name(&name)
            .build()
            .unwrap();
        Self {
            name,
            prefix: remote::unique_prefix(),
            store,
        }
    }

    fn url(&self, key: &str) -> String {
        format!("s3://{}/{}/{key}", self.name, self.prefix)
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

    async fn exists(&self, key: &str) -> bool {
        self.store.head(&self.key(key)).await.is_ok()
    }
}

/// 8 customers in 4 countries uploaded as the `customers` source, with the
/// output in the bucket too.
async fn s3_project(bucket: &Bucket) -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    bucket
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{}\"\n[sources]\ncustomers = \"{}\"\n\
             [tests.by_country]\ncountry = [\"not_null\", {{ accepted_values = [\"SE\", \"NO\", \"DK\", \"FI\"] }}]\n",
            bucket.url("out"),
            bucket.url("data/customers.parquet"),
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

async fn try_run(
    project: &TempProject,
    selector: Option<&str>,
) -> anyhow::Result<Vec<pqflow::internals::report::ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    let picked = selector.map(|s| dag.select(&s.parse::<Selector>().unwrap()).unwrap());
    let options = RunOptions {
        selected: picked.as_ref(),
        ..RunOptions::default()
    };
    runner::run_with(project.path(), &cfg, &dag, &options).await
}

async fn run(
    project: &TempProject,
    selector: Option<&str>,
) -> Vec<pqflow::internals::report::ModelStats> {
    try_run(project, selector).await.unwrap()
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn runs_a_pipeline_on_s3() {
    let bucket = Bucket::new();
    let project = s3_project(&bucket).await;

    let stats = run(&project, None).await;
    let names: Vec<&str> = stats.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["all_customers", "by_country", "inc"]);
    for s in &stats {
        assert_eq!(s.rows_written, 8, "{}", s.name);
        assert!(s.location.starts_with("s3://"), "{}", s.location);
    }

    // Objects landed where expected, and reported sizes match S3.
    assert!(bucket.exists("out/all_customers.parquet").await);
    let by_country = bucket.objects("out/by_country").await;
    for country in ["DK", "FI", "NO", "SE"] {
        let dir = format!("out/by_country/country={country}/");
        assert!(by_country.iter().any(|(k, _)| k.starts_with(&dir)), "{dir}");
    }
    let size: u64 = by_country.iter().map(|(_, s)| s).sum();
    assert_eq!(stats[1].bytes, size);

    // `pqflow test` reads the partitioned S3 output.
    let (cfg, dag) = load_project(project.path()).unwrap();
    let outcomes = checks::run(project.path(), &cfg, &dag).await.unwrap();
    assert!(outcomes.iter().all(|o| o.passed()), "{outcomes:?}");
    let report = inspect::inspect(project.path(), &cfg, &dag, "by_country").await;
    let totals = report.unwrap().totals;
    assert_eq!((totals.bytes, totals.rows), (size, 8));
    let plan = runner::explain(project.path(), &cfg, &dag, "by_country")
        .await
        .unwrap();
    assert!(plan.contains("DataSourceExec"), "{plan}");
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn rerun_removes_stale_s3_partitions() {
    let bucket = Bucket::new();
    let project = s3_project(&bucket).await;
    run(&project, None).await;

    project.write(
        "models/by_country.sql",
        "-- pqflow: partition_by=country\n\
         SELECT customer_id, country FROM all_customers WHERE country <> 'SE'",
    );
    run(&project, Some("by_country")).await;

    let keys = bucket.objects("out/by_country").await;
    assert!(!keys.is_empty());
    assert!(
        keys.iter().all(|(k, _)| !k.contains("country=SE")),
        "{keys:?}"
    );
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn appends_incrementally_on_s3() {
    let bucket = Bucket::new();
    let project = s3_project(&bucket).await;
    run(&project, Some("inc")).await;

    gen::generate(project.path(), 10, 11).await.unwrap();
    bucket
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    let stats = run(&project, Some("inc")).await;
    assert_eq!((stats[0].rows_written, stats[0].total_rows), (3, Some(11)));
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn switching_layout_removes_the_old_s3_object() {
    let bucket = Bucket::new();
    let project = s3_project(&bucket).await;
    run(&project, Some("all_customers")).await;
    assert!(bucket.exists("out/all_customers.parquet").await);

    project.write(
        "models/all_customers.sql",
        "-- pqflow: partition_by=country\nSELECT * FROM customers",
    );
    run(&project, Some("all_customers")).await;
    assert!(!bucket.exists("out/all_customers.parquet").await);
    assert!(!bucket.objects("out/all_customers").await.is_empty());
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn failed_write_keeps_the_previous_s3_output() {
    let bucket = Bucket::new();
    let project = s3_project(&bucket).await;
    run(&project, None).await;
    let table = bucket.objects("out/all_customers.parquet").await;
    let partitions = bucket.objects("out/by_country").await;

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
        assert!(format!("{err:#}").contains("writing model"), "{err:#}");
    }

    assert_eq!(bucket.objects("out/all_customers.parquet").await, table);
    assert_eq!(bucket.objects("out/by_country").await, partitions);
    assert!(bucket
        .objects("out/.all_customers.staging")
        .await
        .is_empty());
    assert!(bucket.objects("out/.by_country.staging").await.is_empty());
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn successful_swap_replaces_the_s3_output_and_removes_staging() {
    let bucket = Bucket::new();
    let project = s3_project(&bucket).await;
    run(&project, None).await;

    project.write(
        "models/all_customers.sql",
        "SELECT customer_id FROM customers WHERE customer_id <= 2",
    );
    project.write(
        "models/by_country.sql",
        "-- pqflow: partition_by=country\n\
         SELECT customer_id, country FROM customers WHERE country = 'SE'",
    );
    let stats = run(&project, None).await;
    assert_eq!(stats[0].rows_written, 2);

    assert!(bucket.exists("out/all_customers.parquet").await);
    let keys = bucket.objects("out/by_country").await;
    assert!(!keys.is_empty());
    assert!(
        keys.iter().all(|(k, _)| k.contains("country=SE")),
        "{keys:?}"
    );
    assert!(bucket
        .objects("out/.all_customers.staging")
        .await
        .is_empty());
    assert!(!bucket.exists("out/.all_customers.staging").await);
    assert!(bucket.objects("out/.by_country.staging").await.is_empty());
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn reports_a_missing_s3_source() {
    let bucket = Bucket::new();
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{}\"\n[sources]\ncustomers = \"{}\"\n",
            bucket.url("out"),
            bucket.url("data/nope.parquet")
        ),
    );
    project.write("models/m.sql", "SELECT * FROM customers");
    let (cfg, dag) = load_project(project.path()).unwrap();
    let err = runner::run(project.path(), &cfg, &dag, None)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "source 'customers' not found at {} (try `pqflow gen-data` first)",
            bucket.url("data/nope.parquet")
        )
    );
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn checks_freshness_of_s3_sources() {
    let bucket = Bucket::new();
    let project = TempProject::new();
    gen::generate(project.path(), 10, 8).await.unwrap();
    bucket
        .upload(
            &project.path().join("data/customers.parquet"),
            "data/customers.parquet",
        )
        .await;
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{}\"\n[sources]\n\
             customers = {{ path = \"{}\", freshness = \"24h\" }}\n",
            bucket.url("out"),
            bucket.url("data/customers.parquet"),
        ),
    );
    let (cfg, _) = load_project(project.path()).unwrap();
    let outcomes = checks::run_freshness(project.path(), &cfg, SystemTime::now())
        .await
        .unwrap();
    assert!(outcomes[0].passed());
    assert_eq!(
        checks::freshness_lines(&outcomes).join("\n"),
        "✓ freshness  customers  age 0h, limit 24h"
    );

    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"{}\"\n[sources]\n\
             customers = {{ path = \"{}\", freshness = \"24h\" }}\n",
            bucket.url("out"),
            bucket.url("raw/customers"),
        ),
    );
    let (cfg, _) = load_project(project.path()).unwrap();
    let outcomes = checks::run_freshness(project.path(), &cfg, SystemTime::now())
        .await
        .unwrap();
    assert!(!outcomes[0].passed());
    assert!(checks::freshness_lines(&outcomes)
        .join("\n")
        .contains("missing at"));
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn reads_csv_columns_by_name_on_s3() {
    let bucket = Bucket::new();
    bucket
        .upload_text("id,amount,qty\n1,10,1\n", "data/sales/v1.csv")
        .await;
    bucket
        .upload_text("id,qty,amount\n2,5,20\n", "data/sales/v2.csv")
        .await;
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nsales = {{ path = \"{}\", format = \"csv\" }}\n",
            bucket.url("data/sales"),
        ),
    );
    project.write("models/m.sql", "SELECT id, amount, qty FROM sales");
    run(&project, None).await;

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

/// Two tests with one prefix are two runs on one output_dir, which overlap.
#[test]
fn tests_that_start_together_get_their_own_prefix() {
    const THREADS: usize = 8;
    const EACH: usize = 1_000;
    let start = Barrier::new(THREADS);
    let prefixes: HashSet<String> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    (0..EACH)
                        .map(|_| remote::unique_prefix())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    assert_eq!(prefixes.len(), THREADS * EACH);
}

fn s3_remote() -> remote::Remote {
    remote::Remote::new(Scheme::S3, "PQFLOW_S3_TEST_BUCKET", |bucket| {
        Arc::new(
            AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()
                .unwrap(),
        )
    })
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn skips_unchanged_models_on_s3() {
    remote::skips_unchanged_models(&s3_remote()).await;
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn rebuilds_after_a_source_object_changes_on_s3() {
    remote::rebuilds_after_a_source_object_changes(&s3_remote()).await;
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn rebuilds_after_a_source_object_is_added_or_removed_on_s3() {
    remote::rebuilds_after_a_source_object_is_added_or_removed(&s3_remote()).await;
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn detects_overlapping_runs_on_s3() {
    remote::detects_overlapping_runs(&s3_remote()).await;
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn replaces_a_directory_output_all_at_once_on_s3() {
    remote::replaces_a_directory_output_all_at_once(&s3_remote()).await;
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn reads_arrow_sources_on_s3() {
    remote::reads_arrow_sources(&s3_remote()).await;
}

/// MinIO copies an object of any size, so the refusal is made up; the upload is real.
#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn sends_an_object_too_large_to_copy_in_parts_on_s3() {
    let bucket = Bucket::new();
    let bytes: Vec<u8> = (0..5_000_000u32).flat_map(u32::to_le_bytes).collect();
    let key = bucket.key("from");
    bucket.store.put(&key, bytes.clone().into()).await.unwrap();
    let store = FakeStore::over(Arc::new(bucket.store.clone()));
    store.refuse_copies_over(1_000_000);
    let ctx = SessionContext::new();
    let url = ObjectStoreUrl::parse(format!("s3://{}", bucket.name)).unwrap();
    ctx.register_object_store(url.as_ref(), Arc::new(store));
    let at = |key| Location::parse(".".as_ref(), &bucket.url(key)).unwrap();

    at("from").rename_to(&ctx, &at("to")).await.unwrap();

    let moved = bucket.store.get(&bucket.key("to")).await.unwrap();
    assert!(moved.bytes().await.unwrap() == bytes);
    assert!(!bucket.exists("from").await);
}

#[tokio::test]
#[ignore = "needs MinIO: docker compose up -d, then scripts/s3-test.sh"]
async fn publishes_a_file_on_s3() {
    let s3 = remote::Remote::new(Scheme::S3, "PQFLOW_S3_TEST_BUCKET", |bucket| {
        let store = AmazonS3Builder::from_env().with_bucket_name(bucket);
        Arc::new(store.build().unwrap())
    });
    remote::publishes_a_file(&s3).await;
}
