//! The columns of the files in a remote source folder, kept from run to run in
//! `<output_dir>/.columns/`, so that a run reads only new files to find them.
//!
//! This is a cache: without it, or with one that can't be read, the files are read again. So it
//! never stops a run, which gets a warning when the storage refuses it. A file
//! that changed has another size, time or ETag, which are what a model is skipped by too. The
//! columns also depend on how the source reads its files and on the version that found them, so
//! both are kept with them, as `kind`.
//!
//! Only a run has it, as only a run may write to `output_dir`.

use crate::events::event::Events;
use crate::storage::location::Location;
use anyhow::{Context, Result};
use datafusion::arrow::array::{
    Array, AsArray, BinaryArray, BooleanArray, RecordBatch, StringArray, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt64Type};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::reader::ChunkReader;
use datafusion::prelude::SessionContext;
use object_store::{ObjectMeta, ObjectStoreExt};
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// The dot keeps it from being any model's output.
const FOLDER: &str = ".columns";
/// The key of the file's metadata that has the `kind`.
const KIND: &str = "pqflow.kind";

/// What `file_schemas` is told about a file.
#[derive(Clone)]
pub(crate) struct Found {
    pub(crate) schema: SchemaRef,
    pub(crate) is_array: bool,
}

impl From<SchemaRef> for Found {
    fn from(schema: SchemaRef) -> Self {
        Self {
            schema,
            is_array: false,
        }
    }
}

/// Where a run keeps them, as an extension of its context.
struct KnownColumns {
    root: Location,
}

/// Let what `ctx` opens use the columns kept in the `output_dir` `root`.
pub(crate) fn attach(ctx: &SessionContext, root: Location) {
    let state = ctx.state_ref();
    let mut state = state.write();
    state
        .config_mut()
        .set_extension(Arc::new(KnownColumns { root }));
}

/// Those of one folder.
pub(super) struct KnownFolder {
    file: Location,
    kind: String,
    files: Files,
}

/// One file as it was when its columns were found.
struct Entry {
    size: u64,
    changed: String,
    found: Found,
}

/// The time and the ETag of a file.
fn changed(meta: &ObjectMeta) -> String {
    let etag = meta.e_tag.as_deref().unwrap_or_default();
    format!("{} {etag}", meta.last_modified.to_rfc3339())
}

impl KnownFolder {
    /// `None` if `ctx` keeps none. `folder` is the address, and `kind` how it is read.
    pub(super) async fn open(ctx: &SessionContext, folder: &str, kind: &str) -> Option<Self> {
        let known = ctx.state_ref().read().config().get_extension();
        let Some(known): Option<Arc<KnownColumns>> = known else {
            return None;
        };
        // Another hash in a new version of Rust only means that the files are read once more.
        let mut hasher = DefaultHasher::new();
        folder.hash(&mut hasher);
        let name = format!("{:016x}.parquet", hasher.finish());
        let file = known.root.join(FOLDER).join(&name);
        let version = env!("CARGO_PKG_VERSION");
        let kind = format!("{version} {folder} {kind}");
        let files = read(ctx, &file, &kind).await;
        let files = files.unwrap_or_else(|e| {
            warn(ctx, &e);
            Files::new()
        });
        Some(Self { file, kind, files })
    }

    /// What `meta` has, if it is the file that was read.
    pub(super) fn get(&self, meta: &ObjectMeta) -> Option<Found> {
        let entry = self.files.get(meta.location.as_ref())?;
        let is_same = entry.size == meta.size && entry.changed == changed(meta);
        is_same.then(|| entry.found.clone())
    }

    /// Keep `found`, which is all that the folder has now, unless it is what was known.
    pub(super) async fn save(&self, ctx: &SessionContext, found: &[(ObjectMeta, Found)]) {
        let is_known = |(meta, _): &(ObjectMeta, Found)| self.get(meta).is_some();
        if found.len() == self.files.len() && found.iter().all(is_known) {
            return;
        }
        let written = match bytes_of(found, &self.kind) {
            Ok(bytes) => write(ctx, &self.file, bytes).await,
            Err(e) => Err(e),
        };
        if let Err(e) = written.with_context(|| format!("writing {}", self.file)) {
            warn(ctx, &e);
        }
    }
}

fn warn(ctx: &SessionContext, e: &anyhow::Error) {
    Events::of(ctx).warn(format!(
        "the columns of a source's files are not remembered, so each run downloads them all: {e:#}"
    ));
}

type Files = HashMap<String, Entry>;

/// No files if there is no such file, or if it is broken: then it is replaced.
async fn read(ctx: &SessionContext, file: &Location, kind: &str) -> Result<Files> {
    let reading = || format!("reading {file}");
    let files = if let Some(path) = file.local_path() {
        match std::fs::File::open(path) {
            Ok(file) => parse(file, kind),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Files::new()),
            Err(e) => return Err(e).with_context(reading),
        }
    } else {
        let (store, key) = file.store(ctx)?;
        match store.get(&key).await {
            Ok(got) => parse(got.bytes().await.with_context(reading)?, kind),
            Err(object_store::Error::NotFound { .. }) => return Ok(Files::new()),
            Err(e) => return Err(e).with_context(reading),
        }
    };
    Ok(files.unwrap_or_default())
}

/// In one step, so that a run that is stopped leaves the old one or the new one. Two sources of
/// one folder can write at the same time, each to a file of its own first.
async fn write(ctx: &SessionContext, file: &Location, bytes: Vec<u8>) -> Result<()> {
    let Some(path) = file.local_path() else {
        let (store, key) = file.store(ctx)?;
        store.put(&key, bytes.into()).await?;
        return Ok(());
    };
    let folder = path.parent().context("it has no folder")?;
    std::fs::create_dir_all(folder)?;
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let count = COUNT.fetch_add(1, Ordering::Relaxed);
    let staged = path.with_extension(format!("staging-{count}"));
    std::fs::write(&staged, bytes)?;
    std::fs::rename(staged, path)?;
    Ok(())
}

fn schema(kind: &str) -> Schema {
    let field = |name: &str, data_type| Field::new(name, data_type, false);
    let fields = vec![
        field("file", DataType::Utf8),
        field("size", DataType::UInt64),
        field("changed", DataType::Utf8),
        field("is_array", DataType::Boolean),
        field("columns", DataType::Binary),
    ];
    let kind = (KIND.to_string(), kind.to_string());
    Schema::new_with_metadata(fields, HashMap::from([kind]))
}

/// As a Parquet file, which keeps columns that many files share only once.
fn bytes_of(found: &[(ObjectMeta, Found)], kind: &str) -> Result<Vec<u8>> {
    let columns = found.iter().map(|(_, found)| {
        let mut writer = StreamWriter::try_new(Vec::new(), &found.schema)?;
        writer.finish()?;
        Ok(writer.into_inner()?)
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let metas = || found.iter().map(|(meta, _)| meta);
    let schema = Arc::new(schema(kind));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter_values(metas().map(|m| &m.location))),
            Arc::new(UInt64Array::from_iter_values(metas().map(|m| m.size))),
            Arc::new(StringArray::from_iter_values(metas().map(changed))),
            Arc::new(BooleanArray::from_iter(
                found.iter().map(|(_, found)| Some(found.is_array)),
            )),
            Arc::new(BinaryArray::from_iter_values(columns)),
        ],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    Ok(writer.into_inner()?)
}

/// No files for another `kind`.
fn parse(file: impl ChunkReader + 'static, kind: &str) -> Result<Files> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let expected = schema(kind);
    if **reader.schema() != expected {
        return Ok(Files::new());
    }
    let mut files = Files::new();
    for batch in reader.build()? {
        let batch = batch?;
        let (names, changed) = (batch.column(0).as_string::<i32>(), batch.column(2));
        let changed = changed.as_string::<i32>();
        let sizes = batch.column(1).as_primitive::<UInt64Type>();
        let (are_arrays, columns) = (batch.column(3).as_boolean(), batch.column(4));
        let columns = columns.as_binary::<i32>();
        for row in 0..names.len() {
            let found = Found {
                schema: StreamReader::try_new(columns.value(row), None)?.schema(),
                is_array: are_arrays.value(row),
            };
            let entry = Entry {
                size: sizes.value(row),
                changed: changed.value(row).to_string(),
                found,
            };
            files.insert(names.value(row).to_string(), entry);
        }
    }
    Ok(files)
}
