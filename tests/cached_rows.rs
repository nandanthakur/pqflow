//! With a `memory_limit`, the rows a model caches between steps go to
//! temporary files, so they don't add to the memory the run uses.

mod common;

use common::TempProject;
use datafusion::prelude::*;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// Counts the bytes in use, which the memory pool's own numbers leave out.
struct Counting;

// SAFETY: every call goes to `System` unchanged; only counters are added.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(live, Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout);
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const MB: usize = 1 << 20;
/// Bytes of text in the source, all of it inside every window.
const CACHED: usize = 200_000 * 1000;

/// 200,000 rows over ten days, each with 1,000 bytes that compress well.
async fn write_events(project: &TempProject) {
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let sql = format!(
        "COPY (SELECT value AS id, DATE '2026-01-01' + CAST(value % 10 AS INT) AS day, \
         TIMESTAMP '2026-01-01 00:00:00' AS ts, repeat(CAST(value AS VARCHAR), 1000 / \
         LENGTH(CAST(value AS VARCHAR))) AS payload FROM generate_series(1, 200000)) \
         TO '{}' STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

/// The settings of each kind of model that caches rows.
const CACHING: [(&str, &str); 5] = [
    (
        "lookback",
        "materialized=incremental\n-- pqflow: updated_at=ts\n-- pqflow: partition_by=day\n\
         -- pqflow: lookback=\"30 days\"",
    ),
    (
        "refresh",
        "materialized=incremental\n-- pqflow: updated_at=ts\n-- pqflow: partition_by=day\n\
         -- pqflow: refresh=[{ within = \"30 days\", every = \"run\" }]",
    ),
    (
        "target_rows_per_file",
        "partition_by=day\n-- pqflow: target_rows_per_file=10000",
    ),
    (
        "unique_key",
        "materialized=incremental\n-- pqflow: updated_at=ts\n-- pqflow: unique_key=id",
    ),
    (
        "keep_history",
        "materialized=incremental\n-- pqflow: updated_at=ts\n-- pqflow: unique_key=id\n\
         -- pqflow: keep_history=true",
    ),
];

fn write_project(project: &TempProject, limit: &str, header: &str, select: &str) {
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\nmemory_limit = \"{limit}\"\nmax_row_group_size = 1000\n\
             [sources]\nevents = \"data/events.parquet\"\n"
        ),
    );
    project.write("models/m.sql", &format!("-- pqflow: {header}\n{select}"));
}

async fn run(project: &TempProject) -> anyhow::Result<()> {
    let loaded = load_project(project.path())?;
    runner::run_with(&Work::on(&loaded), &RunOptions::default()).await?;
    Ok(())
}

async fn count(project: &TempProject) -> usize {
    let out = project.path().join("out/m");
    let single = project.path().join("out/m.parquet");
    let path = if out.exists() { out } else { single };
    SessionContext::new()
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap()
        .count()
        .await
        .unwrap()
}

/// One test, so nothing else allocates while a run is measured.
#[tokio::test(flavor = "multi_thread")]
async fn cached_rows_stay_out_of_memory_under_a_limit() {
    for (kind, header) in CACHING {
        let project = TempProject::new();
        write_events(&project).await;
        write_project(&project, "64MB", header, "SELECT * FROM events");
        // These two cache rows only once there is an output.
        if matches!(kind, "lookback" | "refresh") {
            run(&project).await.unwrap();
        }
        let before = LIVE.load(Ordering::Relaxed);
        PEAK.store(before, Ordering::Relaxed);
        run(&project).await.unwrap();
        let used = PEAK.load(Ordering::Relaxed) - before;
        assert!(
            used < CACHED,
            "{kind} used {} MB, but its cached rows alone are {} MB",
            used / MB,
            CACHED / MB
        );
        assert_eq!(count(&project).await, 200_000, "{kind}");
    }
    // The bad rows are written as they come, so half of them don't add up either.
    let table = [("table", "materialized=table", CACHED / 2)];
    let caching = CACHING.map(|(kind, header)| (kind, header, CACHED));
    for (kind, header, most) in table.into_iter().chain(caching) {
        if kind == "target_rows_per_file" {
            continue;
        }
        let project = TempProject::new();
        write_events(&project).await;
        let select = "SELECT *, id % 2 AS half FROM events";
        write_project(&project, "64MB", header, select);
        let config = project.path().join("pqflow.toml");
        let checked = std::fs::read_to_string(&config).unwrap()
            + "[tests.m]\nhalf = [{ check = { range = { max = 0 } }, severity = \"quarantine\" }]\n";
        std::fs::write(&config, checked).unwrap();
        if matches!(kind, "lookback" | "refresh") {
            run(&project).await.unwrap();
        }
        let before = LIVE.load(Ordering::Relaxed);
        PEAK.store(before, Ordering::Relaxed);
        run(&project).await.unwrap();
        let used = PEAK.load(Ordering::Relaxed) - before;
        eprintln!("{kind} with half in quarantine used {} MB", used / MB);
        assert!(
            used < most,
            "{kind} with half in quarantine used {} MB",
            used / MB
        );
        assert_eq!(count(&project).await, 100_000, "{kind}");
    }
}
