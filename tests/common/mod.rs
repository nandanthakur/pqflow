#![allow(dead_code)]

pub mod cut;
pub mod fake_store;
#[cfg(feature = "postgres")]
pub mod postgres;
pub mod remote;
pub mod shop;
pub mod workbook;

use datafusion::arrow::array::{ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::Int32Type;
use datafusion::arrow::ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
use datafusion::arrow::ipc::MetadataVersion;
use datafusion::prelude::*;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// An address where nobody listens for as long as this lives. The port is taken, so no other test can get
/// it. One that a listener had and gave back can answer again at any moment.
pub struct ClosedPort(tokio::net::TcpSocket);

impl ClosedPort {
    pub fn new() -> Self {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        Self(socket)
    }

    pub fn address(&self) -> std::net::SocketAddr {
        self.0.local_addr().unwrap()
    }
}

/// A throwaway project directory, removed on drop. Avoids a `tempfile` dependency.
pub struct TempProject {
    dir: PathBuf,
}

impl TempProject {
    pub fn new() -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "pqflow-test-{}-{nanos}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(dir.join("models")).unwrap();
        Self { dir }
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    pub fn write(&self, rel: &str, text: &str) {
        std::fs::write(self.dir.join(rel), text).unwrap();
    }
}

impl Drop for TempProject {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// (id, day of January 2026, country)
pub type Row = (i64, u32, &'static str);

pub async fn write_events(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/events.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, day, c)| format!("({id}, TIMESTAMP '2026-01-{day:02} 00:00:00', '{c}')"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, ts, country)) TO '{}' STORED AS PARQUET",
        path.display()
    );
    let ctx = SessionContext::new();
    ctx.sql(&sql).await.unwrap().collect().await.unwrap();
}

pub async fn ids(path: &Path) -> Vec<i64> {
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    ctx.register_table("t", df.into_view()).unwrap();
    let batches = ctx
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

/// The columns `id`, `label` and the dictionary-encoded `kind`, in batches of
/// 50,000 rows, about 30 bytes each.
fn arrow_batches(ids: Range<i64>) -> Vec<RecordBatch> {
    let ids: Vec<i64> = ids.collect();
    ids.chunks(50_000)
        .map(|ids| {
            let labels =
                StringArray::from_iter_values(ids.iter().map(|i| format!("label {i:010}")));
            let kinds: DictionaryArray<Int32Type> = ids.iter().map(|_| "same").collect();
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
                ("label", Arc::new(labels)),
                ("kind", Arc::new(kinds)),
            ])
            .unwrap()
        })
        .collect()
}

/// An Arrow IPC file whose header and buffers are padded to `alignment` bytes;
/// arrow-rs and DataFusion write 64, other writers 8.
pub fn arrow_file(alignment: usize, ids: Range<i64>) -> Vec<u8> {
    let batches = arrow_batches(ids);
    let options = IpcWriteOptions::try_new(alignment, false, MetadataVersion::V5).unwrap();
    let schema = batches[0].schema();
    let mut writer = FileWriter::try_new_with_options(Vec::new(), &schema, options).unwrap();
    for batch in &batches {
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
    writer.into_inner().unwrap()
}

/// The same rows in the Arrow IPC stream format, which has no footer.
pub fn arrow_stream(ids: Range<i64>) -> Vec<u8> {
    let batches = arrow_batches(ids);
    let mut writer = StreamWriter::try_new(Vec::new(), &batches[0].schema()).unwrap();
    for batch in &batches {
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
    writer.into_inner().unwrap()
}
