//! What a model read, and whether it has changed since. Modification time and size (and the
//! ETag, for an object) are the change signals. Whether they changed is all that is ever
//! asked, so a list of files is kept as its hash: a source of thousands of files adds one
//! line to each model that reads it.

use crate::project::config::{Compression, Encoding, FileSource, Layout, Source, SourceFormat};
use crate::project::dag::{reads, Model, Reads};
use crate::project::loaded::Loaded;
use crate::project::output_paths::model_output;
use crate::storage::location::{below, Location};
use crate::util::column_types::type_name;
use crate::util::files::{record, shown_in, Snapshot};
use crate::util::requests::in_order;
use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Modification time and size of a file, plus the ETag of an object.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Stamp {
    secs: u64,
    nanos: u32,
    size: u64,
    /// Only for an object in remote storage, and only when the store gives one.
    #[serde(default)]
    etag: Option<String>,
}

/// The files under a path, by path text.
type Files = BTreeMap<String, Stamp>;

/// A hash of `Files`: another one means that a file was added, changed or removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SavedFiles")]
pub(super) struct FilesHash(String);

impl FilesHash {
    /// A hash that differs between Rust versions only causes one rebuild.
    fn of(files: &Files) -> Self {
        let mut hasher = DefaultHasher::new();
        format!("{files:?}").hash(&mut hasher);
        Self(format!("{:016x}", hasher.finish()))
    }

    /// What `output_id` returned.
    pub(super) fn from_id(id: &str) -> Self {
        Self(id.to_string())
    }
}

/// The files of an input as a state file has them.
#[derive(Deserialize)]
#[serde(untagged)]
enum SavedFiles {
    Hash(String),
    /// Written by version 1.
    List(Files),
}

impl From<SavedFiles> for FilesHash {
    fn from(saved: SavedFiles) -> Self {
        match saved {
            SavedFiles::Hash(hash) => Self(hash),
            SavedFiles::List(files) => Self::of(&files),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct SourceInput {
    /// The path as written in `pqflow.toml`.
    path: String,
    /// Absent in state written before M27, which only read Parquet.
    #[serde(default)]
    format: SourceFormat,
    /// The configured compression, absent for none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compression: Option<Compression>,
    /// How the files are read, each absent when it is the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sheet: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    has_header: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delimiter: Option<u8>,
    /// The declared types, by the names that `type_name` gives them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    columns: BTreeMap<String, String>,
    /// The type and the format of those that have one.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    formats: BTreeMap<String, (String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    file_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    encoding: Option<Encoding>,
    #[serde(default, skip_serializing_if = "Layout::is_plain")]
    layout: Layout,
    pub(super) files: FilesHash,
}

/// What a model read: its sources (through views too) and the outputs of the
/// models it reads.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inputs {
    #[serde(default)]
    pub(super) sources: BTreeMap<String, SourceInput>,
    #[serde(default)]
    pub(super) models: BTreeMap<String, FilesHash>,
    /// The inputs that could not be measured, such as `source 'orders'`. With one (a database, or
    /// a remote listing that failed) the model is never up to date.
    #[serde(skip)]
    pub(super) unmeasured: BTreeSet<String>,
}

impl Inputs {
    /// Whether all of it can be compared with the next run's, and a model is part of it.
    pub(crate) fn is_measured_with_models(&self) -> bool {
        self.unmeasured.is_empty() && !self.models.is_empty()
    }
}

/// What a run has measured. Everything is measured once: a source when the first model that
/// reads it is about to be built, so that a file changed after that is seen as changed next
/// time, and the output of a model when the first of its readers is, as nothing in the run
/// writes to it after that. `None` is an input that could not be measured.
#[derive(Default)]
pub struct Measured {
    sources: BTreeMap<String, Option<SourceInput>>,
    models: BTreeMap<String, Option<FilesHash>>,
}

impl Measured {
    /// Measure what `models` read and is not known yet, several at the same time. One that the
    /// config is wrong about is left to `inputs`, which can say whose it is.
    pub async fn add(
        &mut self,
        ctx: &SessionContext,
        loaded: &Loaded,
        models: impl IntoIterator<Item = &Model>,
    ) {
        let (mut sources, mut tables) = (BTreeSet::new(), BTreeMap::new());
        for model in models {
            let read = reads(loaded.dag(), model);
            sources.extend(read.sources);
            tables.extend(read.tables);
        }
        sources.retain(|name| !self.sources.contains_key(*name));
        tables.retain(|name, _| !self.models.contains_key(*name));
        let sources = sources.into_iter().map(|name| async move {
            let input = source_input(ctx, loaded, name).await;
            Some((name.to_string(), input.ok()?))
        });
        let sources: Vec<_> = in_order(sources.collect()).collect().await;
        self.sources.extend(sources.into_iter().flatten());
        let tables = tables.into_iter().map(|(name, table)| async move {
            let files = output_files(ctx, loaded, table).await;
            Some((name.to_string(), files.ok()?))
        });
        let tables: Vec<_> = in_order(tables.collect()).collect().await;
        self.models.extend(tables.into_iter().flatten());
    }

    /// What `model` reads. An input in remote storage is stamped from its object listing; one
    /// that cannot be listed leaves the result never up to date, so the model is built and the
    /// build reports what is wrong with the source.
    pub async fn inputs(
        &mut self,
        ctx: &SessionContext,
        loaded: &Loaded,
        model: &Model,
    ) -> Result<Inputs> {
        self.add(ctx, loaded, [model]).await;
        let Reads { sources, tables } = reads(loaded.dag(), model);
        let mut inputs = Inputs::default();
        for name in sources {
            let input = match self.sources.get(name) {
                Some(input) => input.clone(),
                None => source_input(ctx, loaded, name).await?,
            };
            match input {
                Some(input) => {
                    inputs.sources.insert(name.to_string(), input);
                }
                None => {
                    inputs.unmeasured.insert(format!("source '{name}'"));
                }
            }
        }
        for (name, table) in tables {
            let files = match self.models.get(name) {
                Some(files) => files.clone(),
                None => output_files(ctx, loaded, table).await?,
            };
            match files {
                Some(files) => {
                    inputs.models.insert(name.to_string(), files);
                }
                None => {
                    inputs.unmeasured.insert(format!("model '{name}'"));
                }
            }
        }
        Ok(inputs)
    }
}

async fn output_files(
    ctx: &SessionContext,
    loaded: &Loaded,
    table: &Model,
) -> Result<Option<FilesHash>> {
    let files = stamps_of(ctx, &model_output(loaded, table)?, |_| true).await;
    Ok(files.as_ref().map(FilesHash::of))
}

/// Whether nothing can tell if the source `name` has changed, so that a model which reads it is
/// built by every run.
pub(crate) fn is_never_measured(loaded: &Loaded, name: &str) -> bool {
    match loaded.config().sources.get(name) {
        Some(Source::File(file)) => {
            Location::parse(loaded.root(), &file.path).is_ok_and(|location| location.is_web())
        }
        Some(Source::Connector(_)) => true,
        None => false,
    }
}

/// The source `name` right now; `None` when whether it changed can't be told.
async fn source_input(
    ctx: &SessionContext,
    loaded: &Loaded,
    name: &str,
) -> Result<Option<SourceInput>> {
    let source = loaded.config().sources.get(name);
    let file = match source.with_context(|| format!("unknown source '{name}'"))? {
        Source::File(file) => file,
        // Most have no files to stamp, and are never opened just to measure them. Changes
        // inside a database can't be seen from its file's stamp.
        Source::Connector(_) => return Ok(None),
    };
    let location =
        Location::parse(loaded.root(), &file.path).with_context(|| format!("source '{name}'"))?;
    // A web address can't be listed and its server may change the file
    // without a trace, so a model reading one is never up to date.
    if location.is_web() {
        return Ok(None);
    }
    let Some(compression) = configured_compression(ctx, file, &location).await else {
        return Ok(None);
    };
    let files = stamps_of(ctx, &location, |below| file.reads(below)).await;
    Ok(files.map(|files| SourceInput {
        path: file.path.clone(),
        format: file.format,
        compression: Some(compression).filter(|c| *c != Compression::None),
        sheet: file.sheet.clone(),
        has_header: (!file.has_header).then_some(false),
        delimiter: Some(file.delimiter).filter(|d| *d != b','),
        columns: (file.columns.iter())
            .map(|(name, data_type)| (name.clone(), type_name(data_type)))
            .collect(),
        formats: (file.formats.iter())
            .map(|(name, (data_type, written))| {
                (name.clone(), (type_name(data_type), written.text()))
            })
            .collect(),
        file_name: file.file_name.clone(),
        encoding: file.encoding,
        layout: file.layout.clone(),
        files: FilesHash::of(&files),
    }))
}

/// What the source is configured to read with. A name's guess needs to know
/// whether the path is a single file; `None` when that can't be told, which
/// must never read as "uncompressed".
async fn configured_compression(
    ctx: &SessionContext,
    source: &FileSource,
    location: &Location,
) -> Option<Compression> {
    if source.compression.is_some() || Compression::guess(&source.path) == Compression::None {
        return Some(source.configured(false));
    }
    let single_file = location.is_file(ctx).await.ok()?;
    Some(source.configured(single_file))
}

/// Identifies an output's files as they are now: it changes with any rebuild,
/// rollback or compaction. `None` when they cannot be listed.
pub(crate) async fn output_id(ctx: &SessionContext, output: &Location) -> Option<String> {
    Some(FilesHash::of(&stamps_of(ctx, output, |_| true).await?).0)
}

/// The stamp of every file under `location` that `is_read` takes, given its path from there;
/// `None` when a remote listing fails, which must never read as "no files".
async fn stamps_of(
    ctx: &SessionContext,
    location: &Location,
    is_read: impl Fn(&str) -> bool,
) -> Option<Files> {
    match location.local_path() {
        Some(path) => Some(stamps(path, is_read)),
        None => remote_stamps(ctx, location, is_read).await.ok(),
    }
}

async fn remote_stamps(
    ctx: &SessionContext,
    location: &Location,
    is_read: impl Fn(&str) -> bool,
) -> Result<Files> {
    let (_, root) = location.store(ctx)?;
    let objects = location.object_metas(ctx).await?;
    Ok(objects
        .into_iter()
        .filter(|(_, meta)| is_read(&below(&meta.location, &root)))
        .map(|(object, meta)| {
            let since = SystemTime::from(meta.last_modified)
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let stamp = Stamp {
                secs: since.as_secs(),
                nanos: since.subsec_nanos(),
                size: meta.size,
                etag: meta.e_tag,
            };
            (object.url(), stamp)
        })
        .collect())
}

fn stamps(root: &Path, is_read: impl Fn(&str) -> bool) -> Files {
    let mut snapshot = Snapshot::new();
    record(root, &mut snapshot);
    snapshot
        .into_iter()
        .filter(|(path, _)| is_read(&shown_in(root, path)))
        .map(|(path, (modified, size))| {
            let since = modified.duration_since(UNIX_EPOCH).unwrap_or_default();
            let stamp = Stamp {
                secs: since.as_secs(),
                nanos: since.subsec_nanos(),
                size,
                etag: None,
            };
            (path.to_string_lossy().into_owned(), stamp)
        })
        .collect()
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::outputs::state::State;
    use std::collections::BTreeMap as Map;

    pub(in crate::outputs::state) fn inputs(path: &str, size: u64) -> Inputs {
        let files = Files::from([("data/orders.parquet".to_string(), stamp(size))]);
        Inputs {
            sources: Map::from([(
                "orders".to_string(),
                SourceInput {
                    path: path.to_string(),
                    format: SourceFormat::Parquet,
                    compression: None,
                    sheet: None,
                    has_header: None,
                    delimiter: None,
                    columns: Map::new(),
                    formats: Map::new(),
                    file_name: None,
                    encoding: None,
                    layout: Layout::default(),
                    files: FilesHash::of(&files),
                },
            )]),
            ..Inputs::default()
        }
    }

    fn stamp(size: u64) -> Stamp {
        Stamp {
            secs: 1,
            nanos: 2,
            size,
            etag: None,
        }
    }

    /// Another hash would rebuild every model once.
    #[test]
    fn the_hash_of_a_file_list_stays_the_same() {
        let mut files = Files::from([("data/a.parquet".to_string(), stamp(3))]);
        assert_eq!(FilesHash::of(&files).0, "d102e825efdd36b4");
        let tagged = Stamp {
            etag: Some("\"abc\"".into()),
            ..stamp(4)
        };
        files.insert("s3://bucket/b.parquet".to_string(), tagged);
        assert_eq!(FilesHash::of(&files).0, "0861876830d21592");
    }

    #[test]
    fn reads_the_file_lists_of_version_1_and_saves_their_hashes() {
        let text = r#"version = 1
[models.a]
fingerprint = "x"
[models.a.inputs.sources.orders]
path = "o.parquet"
format = "parquet"
[models.a.inputs.sources.orders.files."data/o.parquet"]
secs = 1
nanos = 2
size = 3
[models.a.inputs.models.b."s3://bucket/b.parquet"]
secs = 1
nanos = 2
size = 4
etag = "\"abc\""
[models.a.inputs.models.empty]
"#;
        let state = State::parse(text).unwrap();
        let inputs = &state.models["a"].inputs;
        let orders = Files::from([("data/o.parquet".to_string(), stamp(3))]);
        assert_eq!(inputs.sources["orders"].files, FilesHash::of(&orders));
        let tagged = Stamp {
            etag: Some("\"abc\"".into()),
            ..stamp(4)
        };
        let b = Files::from([("s3://bucket/b.parquet".to_string(), tagged)]);
        assert_eq!(inputs.models["b"], FilesHash::of(&b));
        assert_eq!(inputs.models["empty"], FilesHash::of(&Files::new()));

        let saved = toml::to_string(&state).unwrap();
        assert!(saved.starts_with("version = 2\n"), "{saved}");
        assert!(!saved.contains("secs"), "{saved}");
        assert_eq!(State::parse(&saved).unwrap(), state);
    }

    /// `inputs` with one that could not be measured.
    pub(in crate::outputs::state) fn unmeasured(inputs: Inputs) -> Inputs {
        Inputs {
            unmeasured: BTreeSet::from(["source 'orders'".to_string()]),
            ..inputs
        }
    }
}
