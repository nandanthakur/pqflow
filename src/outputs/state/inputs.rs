//! What a model read, and whether it has changed since. Modification time and size (and the
//! ETag, for an object) are the change signals. Whether they changed is all that is ever
//! asked, so a list of files is kept as its hash: a source of thousands of files adds one
//! line to each model that reads it.

use crate::project::config::{Compression, FileSource, Source, SourceFormat};
use crate::project::dag::{reads, Model, Reads};
use crate::project::loaded::Loaded;
use crate::project::output_paths::model_output;
use crate::storage::location::Location;
use crate::util::files::{record, Snapshot};
use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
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

/// Every file under a path, by path text.
type Files = BTreeMap<String, Stamp>;

/// A hash of `Files`: another one means that a file was added, changed or removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SavedFiles")]
struct FilesHash(String);

impl FilesHash {
    /// A hash that differs between Rust versions only causes one rebuild.
    fn of(files: &Files) -> Self {
        let mut hasher = DefaultHasher::new();
        format!("{files:?}").hash(&mut hasher);
        Self(format!("{:016x}", hasher.finish()))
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
struct SourceInput {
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
    files: FilesHash,
}

/// What a model read: its sources (through views too) and the outputs of the
/// models it reads.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inputs {
    #[serde(default)]
    sources: BTreeMap<String, SourceInput>,
    #[serde(default)]
    models: BTreeMap<String, FilesHash>,
    /// An input could not be measured (a remote listing failed): never up to date.
    #[serde(skip)]
    pub(super) remote: bool,
}

/// Measure what `model` reads right now. An input in remote storage is
/// stamped from its object listing; one that cannot be listed leaves the
/// result never up to date, so the model is built and the build reports what
/// is wrong with the source.
pub async fn measure(ctx: &SessionContext, loaded: &Loaded, model: &Model) -> Result<Inputs> {
    let Reads { sources, tables } = reads(loaded.dag(), model);
    let mut inputs = Inputs::default();
    for name in sources {
        let source = loaded
            .config()
            .sources
            .get(name)
            .with_context(|| format!("model '{}' reads unknown source '{name}'", model.name))?;
        let file = match source {
            Source::File(file) => file,
            // Most have no files to stamp, and are never opened just to measure them. Changes
            // inside a database can't be seen from its file's stamp.
            Source::Connector(_) => {
                inputs.remote = true;
                continue;
            }
        };
        let text = &file.path;
        let location =
            Location::parse(loaded.root(), text).with_context(|| format!("source '{name}'"))?;
        // A web address can't be listed and its server may change the file
        // without a trace, so a model reading one is never up to date.
        if location.is_web() {
            inputs.remote = true;
            continue;
        }
        let Some(compression) = configured_compression(ctx, file, &location).await else {
            inputs.remote = true;
            continue;
        };
        match stamps_of(ctx, &location).await {
            Some(files) => {
                let input = SourceInput {
                    path: text.clone(),
                    format: file.format,
                    compression: Some(compression).filter(|c| *c != Compression::None),
                    sheet: file.sheet.clone(),
                    has_header: (!file.has_header).then_some(false),
                    delimiter: Some(file.delimiter).filter(|d| *d != b','),
                    files: FilesHash::of(&files),
                };
                inputs.sources.insert(name.to_string(), input);
            }
            None => inputs.remote = true,
        }
    }
    for (name, table) in tables {
        match stamps_of(ctx, &model_output(loaded, table)?).await {
            Some(files) => {
                inputs
                    .models
                    .insert(name.to_string(), FilesHash::of(&files));
            }
            None => inputs.remote = true,
        }
    }
    Ok(inputs)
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
    Some(FilesHash::of(&stamps_of(ctx, output).await?).0)
}

/// The stamp of every file under `location`; `None` when a remote listing
/// fails, which must never read as "no files".
async fn stamps_of(ctx: &SessionContext, location: &Location) -> Option<Files> {
    match location.local_path() {
        Some(path) => Some(stamps(path)),
        None => remote_stamps(ctx, location).await.ok(),
    }
}

async fn remote_stamps(ctx: &SessionContext, location: &Location) -> Result<Files> {
    let objects = location.object_metas(ctx).await?;
    Ok(objects
        .into_iter()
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

fn stamps(path: &Path) -> Files {
    let mut snapshot = Snapshot::new();
    record(path, &mut snapshot);
    snapshot
        .into_iter()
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
            remote: true,
            ..inputs
        }
    }
}
