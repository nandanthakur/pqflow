//! What `pqflow run` remembers between runs, so it can skip a model whose
//! definition and inputs have not changed. The state is a TOML file in a local
//! `output_dir`, or an object at the root of a remote one; modification time
//! and size (and the ETag, for an object) are the change signals. Whether they
//! changed is all that is ever asked, so a list of files is kept as its hash:
//! a source of thousands of files adds one line to each model that reads it.
//!
//! A model's fingerprint covers its SQL and the settings that decide its output. A
//! setting added later is hashed only when it is set, so an upgrade doesn't rebuild
//! the models that don't use it. The hashes are pinned in this module's tests.

use crate::config::{Compression, Config, FileSource, Source, SourceFormat};
use crate::dag::{Dag, Model};
use crate::files::{record, Snapshot};
use crate::location::{Location, Scheme};
use crate::output_paths::model_output;
use crate::publish::Published;
use crate::settings::{Materialization, ParquetWrite};
use crate::sql::without_layout;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::{
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutResult, UpdateVersion,
};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::{DefaultHasher, RandomState};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// The state file's name. The leading dot keeps it from being any model's
/// `<name>.parquet`, `<name>/` or `.<name>.staging`.
pub const STATE_FILE: &str = ".pqflow-state.toml";

/// Version 2 keeps a hash where version 1 had the list of files.
const VERSION: i64 = 2;

/// The oldest version that can be read.
const OLDEST_VERSION: i64 = 1;

/// Where a save is written before it replaces the state file.
const TEMP_FILE: &str = ".pqflow-state.toml.tmp";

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
    remote: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    fingerprint: String,
    inputs: Inputs,
    /// A `refresh` model's partitions: date text -> unix seconds of the last
    /// refresh. Empty for every other model.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    refreshed: BTreeMap<String, i64>,
    /// The variable values the model was built with, as `type=text`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    vars: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    version: i64,
    #[serde(default)]
    models: BTreeMap<String, Entry>,
    /// The objects of each directory output in remote storage, as sorted
    /// paths relative to the output. Apart from `models` because a list says
    /// what the output is, not whether it is up to date: `forget`, `--full`
    /// and removing the model from the project all keep it. An output with no
    /// list here is read by prefix.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    outputs: BTreeMap<String, Vec<String>>,
    /// Each model's last successful publish. Apart from `models` because it
    /// says what a database holds: rebuilding a model does not change that.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    published: BTreeMap<String, Published>,
    /// A hash of the SQL each model was last built with. Apart from `models`
    /// because it says what wrote an output's rows: an incremental model keeps
    /// them through `forget`, `--full` and a source that can't be measured.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    sql: BTreeMap<String, String>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            version: VERSION,
            models: BTreeMap::new(),
            outputs: BTreeMap::new(),
            published: BTreeMap::new(),
            sql: BTreeMap::new(),
        }
    }
}

impl State {
    /// The state file for `output_dir`; `None` when it is not a local directory.
    pub fn path(output_dir: &Location) -> Option<PathBuf> {
        output_dir.local_path().map(|dir| dir.join(STATE_FILE))
    }

    /// An empty state when the file does not exist; an error when it cannot be
    /// parsed or comes from another version.
    pub fn load(path: &Path) -> Result<Self> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        Self::parse_file(&text, &path.display().to_string())
    }

    /// `parse`, with an error that names the file `shown` and how to recover.
    fn parse_file(text: &str, shown: &str) -> Result<Self> {
        Self::parse(text).with_context(|| {
            format!("{shown} cannot be used; run `pqflow run --full` once to replace it")
        })
    }

    fn parse(text: &str) -> Result<Self> {
        let table: toml::Table = text.parse()?;
        match table.get("version").and_then(toml::Value::as_integer) {
            Some(OLDEST_VERSION..=VERSION) => Ok(Self {
                version: VERSION,
                ..table.try_into()?
            }),
            Some(other) => bail!(
                "it has version {other}, but this pqflow reads versions {OLDEST_VERSION} to {VERSION}"
            ),
            None => bail!("it has no version"),
        }
    }

    /// Write the state to a temporary file next to `path` and rename it over
    /// `path`, so a failed save leaves the previous file as it was.
    pub fn save(&self, path: &Path) -> Result<()> {
        let temp = path.with_file_name(TEMP_FILE);
        let text = toml::to_string(self).context("serializing the run state")?;
        std::fs::write(&temp, text).with_context(|| format!("writing {}", temp.display()))?;
        std::fs::rename(&temp, path)
            .with_context(|| format!("replacing {} with {}", path.display(), temp.display()))
    }

    /// True if `model` was built from its current definition and `inputs`. A
    /// `refresh` model never is: its partitions come due as time passes.
    pub fn is_up_to_date(&self, model: &Model, inputs: &Inputs) -> bool {
        model.refresh.is_none()
            && !inputs.remote
            && self
                .models
                .get(&model.name)
                .is_some_and(|e| e.fingerprint == fingerprint(model) && e.inputs == *inputs)
    }

    /// True if `model` has an entry built from its current definition, so its
    /// output is known to match it (inputs are not compared).
    pub fn built_as_defined(&self, model: &Model) -> bool {
        self.models
            .get(&model.name)
            .is_some_and(|e| e.fingerprint == fingerprint(model))
    }

    /// True if `model` was built with other variable values than it has now.
    /// A model with no entry, or built without variables, is not changed.
    pub fn vars_changed(&self, model: &Model) -> bool {
        self.models
            .get(&model.name)
            .is_some_and(|e| !e.vars.is_empty() && e.vars != canonical_vars(model))
    }

    /// Make `vars_changed` true for `name` until it is built again: a model it reads
    /// was built with new values, and the run may end before this one is.
    pub(crate) fn mark_vars_changed(&mut self, name: &str) {
        if let Some(entry) = self.models.get_mut(name) {
            // No variable has an empty name, so this equals no set of values.
            entry.vars.insert(String::new(), String::new());
        }
    }

    /// When each partition of `model` was last refreshed. Empty when the
    /// model has no entry or was changed since, so every partition is due.
    pub fn refreshed(&self, model: &Model) -> BTreeMap<String, i64> {
        self.models
            .get(&model.name)
            .filter(|e| e.fingerprint == fingerprint(model))
            .map(|e| e.refreshed.clone())
            .unwrap_or_default()
    }

    /// Remember that `model` was just built from `inputs`, with its
    /// partitions' refresh times.
    pub fn record(&mut self, model: &Model, inputs: Inputs, refreshed: BTreeMap<String, i64>) {
        if inputs.remote {
            self.models.remove(&model.name);
            return;
        }
        let entry = Entry {
            fingerprint: fingerprint(model),
            inputs,
            refreshed,
            vars: canonical_vars(model),
        };
        self.models.insert(model.name.clone(), entry);
    }

    /// Forget a model, so it is rebuilt next time.
    pub fn forget(&mut self, name: &str) {
        self.models.remove(name);
    }

    /// True if `model` was last built with other SQL than it has now, comments
    /// and spacing aside. One built before the SQL was kept is not changed.
    pub(crate) fn sql_changed(&self, model: &Model) -> bool {
        self.sql
            .get(&model.name)
            .is_some_and(|hash| *hash != sql_hash(model))
    }

    /// Remember that the output of `model` is built with its SQL.
    pub(crate) fn record_sql(&mut self, model: &Model) {
        self.sql.insert(model.name.clone(), sql_hash(model));
    }

    /// Drop the entries of models that no longer exist.
    pub fn retain_models(&mut self, dag: &Dag) {
        self.models.retain(|name, _| dag.get(name).is_some());
        self.sql.retain(|name, _| dag.get(name).is_some());
        self.published
            .retain(|name, _| dag.get(name).is_some_and(|m| m.publish.is_some()));
    }

    /// True if `now` is what the last successful publish of `name` wrote.
    pub(crate) fn is_published(&self, name: &str, now: &Published) -> bool {
        self.published.get(name) == Some(now)
    }

    pub(crate) fn record_published(&mut self, name: &str, published: Published) {
        self.published.insert(name.to_string(), published);
    }

    /// The recorded objects of `name`'s directory output, if it has a list.
    pub fn output_list(&self, name: &str) -> Option<&[String]> {
        self.outputs.get(name).map(Vec::as_slice)
    }

    pub(crate) fn set_output_list(&mut self, name: &str, list: Vec<String>) {
        self.outputs.insert(name.to_string(), list);
    }

    /// Take over the object lists of `from`, which a stage's models saved.
    pub(crate) fn adopt_output_lists(&mut self, from: &Self) {
        self.outputs.clone_from(&from.outputs);
    }

    /// This state without its entries, so every model is built, but with what
    /// says how the outputs are now.
    fn without_entries(self) -> Self {
        Self {
            models: BTreeMap::new(),
            ..self
        }
    }
}

fn canonical_vars(model: &Model) -> BTreeMap<String, String> {
    model
        .needed_vars
        .iter()
        .map(|(k, v)| (k.clone(), v.canonical()))
        .collect()
}

/// SQL that doesn't tokenize is hashed as it is written; the DAG has parsed it before.
fn sql_hash(model: &Model) -> String {
    let mut hasher = DefaultHasher::new();
    without_layout(&model.sql)
        .unwrap_or_else(|_| model.sql.clone())
        .hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// The text hashed for the Parquet options of M25, as `ParquetWrite`'s derived
/// `Debug` printed it before later options existed; `None` when none is set.
fn legacy_parquet_text(parquet: &ParquetWrite) -> Option<String> {
    let ParquetWrite {
        compression,
        max_row_group_size,
        bloom_filter_columns,
        statistics,
        // Later than M25: `fingerprint` hashes them.
        max_page_rows: _,
        writer_version: _,
        encodings: _,
    } = parquet;
    let set = (
        compression,
        max_row_group_size,
        bloom_filter_columns,
        statistics,
    );
    (set != (&None, &None, &None, &None)).then(|| {
        format!(
            "ParquetWrite {{ compression: {:?}, max_row_group_size: {:?}, \
             bloom_filter_columns: {:?}, statistics: {:?} }}",
            set.0, set.1, set.2, set.3
        )
    })
}

/// A stable text for the parts of a model's definition that decide its output.
/// A hash that differs between Rust versions only causes one rebuild.
///
/// The patterns name every field, without `..`, so a new setting doesn't compile until
/// it is hashed here or left out with a reason. Hash it only when it is set: a changed
/// hash rebuilds every model that has it.
fn fingerprint(model: &Model) -> String {
    let Model {
        sql,
        partition_by,
        materialization,
        lookback_days,
        refresh,
        target_rows_per_file,
        parquet,
        sort_by,
        unique_key,
        needed_vars,
        // The key the fingerprint is saved under.
        name: _,
        // They follow from the SQL. What the tables hold is compared by `Inputs`.
        deps: _,
        sources: _,
        // This model's part of `needed_vars`.
        variables: _,
        vars: _,
        // Whether an append with new columns fails or adds them. One that failed has no
        // entry, so it runs again, and what a finished one wrote is right with either.
        on_schema_change: _,
        // How the model is run, not what it writes.
        memory_limit: _,
        cluster: _,
        // Copies of the output, apart from it. `State::published` tracks the second one.
        keep_snapshots: _,
        publish: _,
        // Already merged into the settings above.
        header: _,
    } = model;
    let ParquetWrite {
        max_page_rows,
        writer_version,
        encodings,
        // `legacy_parquet_text` hashes them.
        compression: _,
        max_row_group_size: _,
        bloom_filter_columns: _,
        statistics: _,
    } = parquet;
    let mut hasher = DefaultHasher::new();
    let definition = (
        sql,
        partition_by,
        materialization,
        lookback_days,
        refresh,
        target_rows_per_file,
    );
    format!("{definition:?}").hash(&mut hasher);
    // Only when set, so models without these keep their fingerprint.
    if let Some(text) = legacy_parquet_text(parquet) {
        text.hash(&mut hasher);
    }
    let later = (max_page_rows, writer_version, encodings);
    if later != (&None, &None, &None) {
        format!("{later:?}").hash(&mut hasher);
    }
    // Rebuilds once a table whose files don't record their partition types. An
    // incremental model runs every time anyway, and a new fingerprint would
    // make `refresh` forget its times.
    if !partition_by.is_empty() && *materialization == Materialization::Table {
        "partition types".hash(&mut hasher);
    }
    if !sort_by.is_empty() {
        format!("{sort_by:?}").hash(&mut hasher);
    }
    if !unique_key.is_empty() {
        format!("{unique_key:?}").hash(&mut hasher);
    }
    if !needed_vars.is_empty() {
        format!("{:?}", canonical_vars(model)).hash(&mut hasher);
    }
    format!("{:016x}", hasher.finish())
}

/// What a model reads, looking through views.
pub(crate) struct Reads<'a> {
    pub sources: BTreeSet<&'a str>,
    /// The models with an output that it reads, by name.
    pub tables: BTreeMap<&'a str, &'a Model>,
}

pub(crate) fn reads<'a>(dag: &'a Dag, model: &'a Model) -> Reads<'a> {
    let mut sources = BTreeSet::new();
    let mut tables = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut todo = vec![model];
    while let Some(next) = todo.pop() {
        sources.extend(next.sources.iter().map(String::as_str));
        for dep in next.deps.iter().filter_map(|d| dag.get(d)) {
            if dep.has_output() {
                tables.insert(dep.name.as_str(), dep);
            } else if seen.insert(dep.name.as_str()) {
                todo.push(dep);
            }
        }
    }
    Reads { sources, tables }
}

/// The state file of one `output_dir` during a run: where it is and, for a
/// remote one, the version this run last read or wrote, so that a save fails
/// when another run changed the object in between instead of overwriting it.
pub struct StateFile {
    location: Location,
    /// Remote only: `None` while the object is absent.
    version: Option<UpdateVersion>,
    /// A random name for this run, in the first line of a remote state. Without it
    /// runs that start together would save the same text, which has one ETag.
    writer: String,
    /// The store has no conditional put, so saves are plain puts.
    plain_puts: bool,
    /// The no-conditional-put warning was printed (once per run).
    warned: bool,
}

impl StateFile {
    /// Open the state file in `root`. With `read` its contents are loaded;
    /// without it (`--full`) only what doesn't make a model up to date is: the
    /// SQL hashes, and a remote state's object lists and publishes. A state that
    /// can't be parsed is then taken as empty, so the first save replaces it.
    pub async fn open(ctx: &SessionContext, root: &Location, read: bool) -> Result<(Self, State)> {
        let location = root.join(STATE_FILE);
        let mut file = Self {
            location,
            version: None,
            writer: format!("{:016x}", RandomState::new().build_hasher().finish()),
            plain_puts: false,
            warned: false,
        };
        if let Some(path) = file.location.local_path() {
            let state = if read {
                State::load(path)?
            } else {
                State {
                    sql: State::load(path).unwrap_or_default().sql,
                    ..State::default()
                }
            };
            return Ok((file, state));
        }
        let (store, key) = file.location.store(ctx)?;
        let shown = file.location.to_string();
        let read_error = || format!("reading {shown}");
        let (meta, text) = match store.get(&key).await {
            Ok(got) => {
                let meta = got.meta.clone();
                let bytes = got.bytes().await.with_context(read_error)?;
                (Some(meta), Some(String::from_utf8(bytes.to_vec())))
            }
            Err(object_store::Error::NotFound { .. }) => (None, None),
            Err(e) => return Err(e).with_context(read_error),
        };
        if let Some(meta) = meta {
            file.remember(meta.e_tag, meta.version);
        }
        let state = match text {
            None => State::default(),
            Some(text) if read => State::parse_file(&text.with_context(read_error)?, &shown)?,
            Some(text) => text
                .ok()
                .and_then(|text| State::parse(&text).ok())
                .map(State::without_entries)
                .unwrap_or_default(),
        };
        Ok((file, state))
    }

    /// Write `state`. Locally: a temporary file renamed over the old one.
    /// Remotely: a put that only succeeds if the object is still the version
    /// this run read or wrote (or still absent), else the run fails and the
    /// other run's state stays. A put refused because of this run's own write is
    /// no failure (`own_write`). A store without conditional puts gets a plain
    /// put, and a warning the first time.
    pub async fn save(&mut self, ctx: &SessionContext, state: &State) -> Result<()> {
        if let Some(path) = self.location.local_path() {
            return state.save(path);
        }
        let (store, key) = self.location.store(ctx)?;
        let state = toml::to_string(state).context("serializing the run state")?;
        let text = format!("# Saved by run {}\n{state}", self.writer);
        if !self.plain_puts {
            let mode = match &self.version {
                Some(version) => PutMode::Update(version.clone()),
                None => PutMode::Create,
            };
            let options = PutOptions {
                mode,
                ..PutOptions::default()
            };
            match store.put_opts(&key, text.clone().into(), options).await {
                Ok(put) => {
                    let (e_tag, version) = self.version_after_put(&store, &key, put).await?;
                    self.remember(e_tag, version);
                    return Ok(());
                }
                Err(object_store::Error::NotFound { .. }) => return Err(self.removed()),
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => {
                    let meta = self.own_write(&store, &key, &text).await?;
                    self.remember(meta.e_tag, meta.version);
                    return Ok(());
                }
                Err(object_store::Error::NotImplemented { .. }) => self.plain_puts = true,
                Err(e) => return Err(e).with_context(|| format!("writing {}", self.location)),
            }
        }
        if !self.warned {
            self.warned = true;
            eprintln!(
                "warning: the store for {} does not support conditional writes; saving the \
                 run state with a plain put, so overlapping runs are not detected",
                self.location
            );
        }
        store
            .put(&key, text.into())
            .await
            .with_context(|| format!("writing {}", self.location))?;
        Ok(())
    }

    /// Whether this run printed the warning about a store without conditional puts.
    pub fn warned(&self) -> bool {
        self.warned
    }

    /// Whether saves are conditional: false for a store that cannot do
    /// conditional puts, or names no version to condition on.
    pub fn conditional(&self) -> bool {
        !self.plain_puts
    }

    /// Keep the version of the object just read or written. A store that
    /// names no version cannot do conditional puts; Google Cloud Storage
    /// conditions an update on the generation alone, so an ETag is not enough.
    fn remember(&mut self, e_tag: Option<String>, version: Option<String>) {
        let usable = match self.location.scheme() {
            Some(Scheme::Gcs) => version.is_some(),
            _ => e_tag.is_some() || version.is_some(),
        };
        self.plain_puts = !usable;
        self.version = Some(UpdateVersion { e_tag, version });
    }

    /// The e_tag and version to remember after `put` wrote the object. Some
    /// Google Cloud Storage servers send no generation on a put, so it is asked
    /// for with a head request; an object that is not the one just written
    /// (another ETag) was replaced by another run in between.
    async fn version_after_put(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: &ObjectPath,
        put: PutResult,
    ) -> Result<(Option<String>, Option<String>)> {
        if put.version.is_some() || self.location.scheme() != Some(Scheme::Gcs) {
            return Ok((put.e_tag, put.version));
        }
        let meta = match store.head(key).await {
            Ok(meta) => meta,
            Err(object_store::Error::NotFound { .. }) => return Err(self.removed()),
            Err(e) => return Err(e).with_context(|| format!("reading {}", self.location)),
        };
        if put.e_tag.is_some() && meta.e_tag != put.e_tag {
            return Err(self.changed());
        }
        Ok((put.e_tag, meta.version))
    }

    /// The object as this run just wrote it, though the put of `text` was refused;
    /// an error if another run wrote it. The client sends a put again when its
    /// answer is lost, and the store refuses the second because of the first.
    async fn own_write(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: &ObjectPath,
        text: &str,
    ) -> Result<ObjectMeta> {
        let read_error = || format!("reading {} after a refused save", self.location);
        let got = match store.get(key).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Err(self.changed()),
            Err(e) => return Err(e).with_context(read_error),
        };
        let meta = got.meta.clone();
        if got.bytes().await.with_context(read_error)? != text.as_bytes() {
            return Err(self.changed());
        }
        Ok(meta)
    }

    /// The object is not the version this run read or wrote.
    fn changed(&self) -> anyhow::Error {
        anyhow!(
            "two runs overlapped: {} was changed by another run since this run \
             read it, so this run did not save its state over it; run one \
             pqflow command at a time on this output_dir",
            self.location
        )
    }

    /// The object this run read or wrote is gone.
    fn removed(&self) -> anyhow::Error {
        anyhow!(
            "{} was removed by another run since this run read it, so this run \
             did not save its state (two runs overlapped); run one pqflow \
             command at a time on this output_dir",
            self.location
        )
    }
}

/// The saved state, for commands that only read outputs. Locally one that is
/// missing or unreadable is empty: it only decides whether an output may claim
/// its sort order. A remote one also says which objects an output consists
/// of, so failing to read it is an error; without one, outputs are read by
/// prefix.
pub async fn read_saved(ctx: &SessionContext, root: &Location) -> Result<State> {
    if let Some(path) = State::path(root) {
        return Ok(State::load(&path).unwrap_or_default());
    }
    Ok(StateFile::open(ctx, root, true).await?.1)
}

/// Measure what `model` reads right now. An input in remote storage is
/// stamped from its object listing; one that cannot be listed leaves the
/// result never up to date, so the model is built and the build reports what
/// is wrong with the source.
pub async fn measure(
    ctx: &SessionContext,
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    model: &Model,
) -> Result<Inputs> {
    let Reads { sources, tables } = reads(dag, model);
    let mut inputs = Inputs::default();
    for name in sources {
        let source = cfg
            .sources
            .get(name)
            .with_context(|| format!("model '{}' reads unknown source '{name}'", model.name))?;
        let file = match source {
            Source::File(file) => file,
            // A sheet has no files to stamp and is never fetched just to measure
            // it. Changes inside a database can't be seen from its file's stamp.
            Source::Sheet(_) | Source::Database(_) => {
                inputs.remote = true;
                continue;
            }
        };
        let text = &file.path;
        let location =
            Location::parse(project, text).with_context(|| format!("source '{name}'"))?;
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
        match stamps_of(ctx, &model_output(project, cfg, table)?).await {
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
mod tests {
    use super::*;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use std::collections::BTreeMap as Map;
    use std::sync::Arc;

    fn model(name: &str, sql: &str) -> Model {
        let dag = Dag::from_sql(
            Map::from([(name.to_string(), sql.to_string())]),
            &BTreeSet::from(["orders".to_string()]),
        )
        .unwrap();
        dag.get(name).unwrap().clone()
    }

    #[test]
    fn a_model_without_parquet_options_keeps_its_fingerprint() {
        assert_eq!(
            fingerprint(&model("m", "SELECT 1 FROM orders")),
            "17ab1b1ccb4d8310"
        );
    }

    /// Another hash would warn about every incremental model once.
    #[test]
    fn the_sql_hash_stays_the_same() {
        assert_eq!(
            sql_hash(&model("m", "SELECT 1 FROM orders")),
            "81cfdc2e53dae077"
        );
    }

    /// A database source has no state entry, and a build that starts or fails forgets it.
    #[test]
    fn the_sql_is_kept_when_the_entry_is_not() {
        let mut state = State::default();
        let old = model("m", "SELECT 1 FROM orders");
        let new = model("m", "SELECT 2 FROM orders");
        assert!(!state.sql_changed(&old), "never built");
        let unmeasured = Inputs {
            remote: true,
            ..Inputs::default()
        };
        state.record(&old, unmeasured, Map::new());
        state.record_sql(&old);
        state.forget("m");
        assert!(state.models.is_empty());
        assert!(state.sql_changed(&new));
        assert!(!state.sql_changed(&old));
    }

    /// The fingerprint hashes `Debug` text, so renaming a type, variant or
    /// field it covers would rebuild every user's models. A failure here means
    /// that, not that the expected values need updating.
    #[test]
    fn models_with_settings_keep_their_fingerprints() {
        for (settings, expected) in [
            (vec!["partition_by=country"], "fba5d234259cbb1f"),
            (
                vec!["sort_by=[\"id\", \"country DESC\"]"],
                "28d82f8501350d23",
            ),
            (vec!["materialized=view"], "7b04fa129ec4df66"),
            (
                vec!["materialized=incremental", "updated_at=ts"],
                "da1c24273a9a855a",
            ),
            (
                vec![
                    "materialized=incremental",
                    "updated_at=ts",
                    "target_rows_per_file=1000",
                ],
                "3e778ac200cf4446",
            ),
            (
                vec!["materialized=incremental", "updated_at=ts", "unique_key=id"],
                "4af6bcc8f375e0d9",
            ),
            (
                vec![
                    "materialized=incremental",
                    "updated_at=ts",
                    "partition_by=day",
                    "lookback=3 days",
                ],
                "50cf85544db86934",
            ),
            (
                vec![
                    "materialized=incremental",
                    "updated_at=ts",
                    "partition_by=day",
                    "refresh=[{ within = \"3 days\", every = \"run\" }, \
                     { within = \"30 days\", every = \"7 days\" }]",
                ],
                "de7ee47987c30115",
            ),
            (
                vec![
                    "compression=zstd(6)",
                    "max_row_group_size=1000",
                    "bloom_filter_columns=id",
                    "statistics=page",
                ],
                "6685adf8cbafa774",
            ),
            (
                vec![
                    "max_page_rows=100",
                    "writer_version=2.0",
                    "encodings={ id = \"delta_binary_packed\" }",
                ],
                "11ce66f6ce087b02",
            ),
        ] {
            let header: String = settings
                .iter()
                .map(|s| format!("-- pqflow: {s}\n"))
                .collect();
            let model = model("m", &format!("{header}SELECT id FROM orders"));
            assert_eq!(fingerprint(&model), expected, "{settings:?}");
        }
    }

    #[test]
    fn a_model_with_variables_keeps_its_fingerprint() {
        let vars = toml::from_str("country = \"DE\"\nyear = 2026\nrate = 0.5\nall = true").unwrap();
        let dag = Dag::from_sql(
            Map::from([(
                "m".to_string(),
                "SELECT $country, $year, $rate, $all FROM orders".to_string(),
            )]),
            &BTreeSet::from(["orders".to_string()]),
        )
        .unwrap()
        .with_vars(&crate::vars::from_config(&vars).unwrap());
        assert_eq!(fingerprint(dag.get("m").unwrap()), "5889dc4b3b7c1f90");
    }

    /// Models that set M25 options keep their fingerprint when later options
    /// exist, so the text hashed for them is pinned.
    #[test]
    fn m25_options_keep_their_hashed_text() {
        let mut m = model("m", "SELECT 1 FROM orders");
        m.parquet.compression = Some("zstd(6)".parse().unwrap());
        m.parquet.max_row_group_size = Some(1000);
        m.parquet.bloom_filter_columns = Some(vec!["id".into()]);
        m.parquet.statistics = Some("page".parse().unwrap());
        assert_eq!(
            legacy_parquet_text(&m.parquet).unwrap(),
            "ParquetWrite { compression: Some(Zstd(6)), max_row_group_size: Some(1000), \
             bloom_filter_columns: Some([\"id\"]), statistics: Some(Page) }"
        );
    }

    #[test]
    fn each_new_parquet_option_changes_the_fingerprint() {
        let plain = model("m", "SELECT 1 FROM orders");
        let mut pages = plain.clone();
        pages.parquet.max_page_rows = Some(100);
        let mut version = plain.clone();
        version.parquet.writer_version = Some("2.0".parse().unwrap());
        let mut encoded = plain.clone();
        encoded.parquet.encodings = Some(BTreeMap::from([(
            "id".to_string(),
            crate::settings::Encoding::DeltaBinaryPacked,
        )]));
        let prints: BTreeSet<String> = [&plain, &pages, &version, &encoded]
            .into_iter()
            .map(fingerprint)
            .collect();
        assert_eq!(prints.len(), 4);
    }

    #[test]
    fn a_parquet_option_changes_the_fingerprint() {
        let plain = model("m", "SELECT 1 FROM orders");
        let mut tuned = plain.clone();
        tuned.parquet.compression = Some("snappy".parse().unwrap());
        assert_ne!(fingerprint(&plain), fingerprint(&tuned));
    }

    fn inputs(path: &str, size: u64) -> Inputs {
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

    /// A scratch directory, removed on drop.
    struct Scratch(PathBuf);

    impl std::ops::Deref for Scratch {
        type Target = Path;
        fn deref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn scratch(name: &str) -> Scratch {
        let dir = std::env::temp_dir().join(format!("pqflow-state-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }

    #[test]
    fn matches_only_the_recorded_definition_and_inputs() {
        let m = model("a", "SELECT * FROM orders");
        let mut state = State::default();
        assert!(!state.is_up_to_date(&m, &inputs("o.parquet", 5)));
        state.record(&m, inputs("o.parquet", 5), Map::new());
        assert!(state.is_up_to_date(&m, &inputs("o.parquet", 5)));
        assert!(!state.is_up_to_date(&m, &inputs("o.parquet", 6)));
        assert!(!state.is_up_to_date(&m, &inputs("other.parquet", 5)));
        let edited = model("a", "SELECT id FROM orders");
        assert!(!state.is_up_to_date(&edited, &inputs("o.parquet", 5)));
    }

    #[test]
    fn a_model_with_a_remote_input_is_never_up_to_date() {
        let m = model("a", "SELECT * FROM orders");
        let remote = Inputs {
            remote: true,
            ..inputs("s3://bucket/orders.parquet", 5)
        };
        let mut state = State::default();
        state.record(&m, remote.clone(), Map::new());
        assert!(state.models.is_empty());
        // Even an entry that matches (from an older state file) is not trusted.
        state.models.insert(
            "a".into(),
            Entry {
                fingerprint: fingerprint(&m),
                inputs: remote.clone(),
                refreshed: Map::new(),
                vars: Map::new(),
            },
        );
        assert!(!state.is_up_to_date(&m, &remote));
    }

    const REFRESH: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
        -- pqflow: partition_by=day\n-- pqflow: refresh=[{ within = \"3 days\", every = \"run\" }]\n";

    #[test]
    fn a_refresh_model_is_never_up_to_date() {
        let m = model("a", &format!("{REFRESH}SELECT * FROM orders"));
        let mut state = State::default();
        state.record(&m, inputs("o.parquet", 5), Map::new());
        assert!(!state.is_up_to_date(&m, &inputs("o.parquet", 5)));
    }

    #[test]
    fn refresh_times_belong_to_the_current_definition() {
        let m = model("a", &format!("{REFRESH}SELECT * FROM orders"));
        let times = Map::from([("2026-01-31".to_string(), 100)]);
        let mut state = State::default();
        assert!(state.refreshed(&m).is_empty());
        state.record(&m, inputs("o.parquet", 5), times.clone());
        assert_eq!(state.refreshed(&m), times);
        let edited = model("a", &format!("{REFRESH}SELECT id FROM orders"));
        assert!(state.refreshed(&edited).is_empty());
    }

    #[test]
    fn loads_a_state_file_without_refresh_times() {
        let dir = scratch("no-refreshed");
        let path = dir.join(STATE_FILE);
        std::fs::write(
            &path,
            "version = 1\n[models.a]\nfingerprint = \"x\"\n[models.a.inputs]\n",
        )
        .unwrap();
        let state = State::load(&path).unwrap();
        assert!(state.models["a"].refreshed.is_empty());
    }

    #[test]
    fn saves_and_loads() {
        let dir = scratch("roundtrip");
        let path = dir.join(STATE_FILE);
        assert_eq!(State::load(&path).unwrap(), State::default());
        let mut state = State::default();
        state.record(
            &model("a", "SELECT * FROM orders"),
            inputs("o.parquet", 5),
            Map::new(),
        );
        state.save(&path).unwrap();
        assert_eq!(State::load(&path).unwrap(), state);
        assert!(!dir.join(TEMP_FILE).exists(), "temp file left behind");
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

    #[test]
    fn a_failed_save_keeps_the_previous_file() {
        let dir = scratch("failed-save");
        let path = dir.join(STATE_FILE);
        State::default().save(&path).unwrap();
        let before = std::fs::read_to_string(&path).unwrap();
        let mut state = State::default();
        state.record(
            &model("a", "SELECT * FROM orders"),
            inputs("o.parquet", 5),
            Map::new(),
        );

        // A directory where the temp file goes makes the write fail.
        std::fs::create_dir(dir.join(TEMP_FILE)).unwrap();
        assert!(state.save(&path).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

        // A stale temp file is overwritten, not read.
        std::fs::remove_dir(dir.join(TEMP_FILE)).unwrap();
        std::fs::write(dir.join(TEMP_FILE), "stale").unwrap();
        state.save(&path).unwrap();
        assert_eq!(State::load(&path).unwrap(), state);
        assert!(!dir.join(TEMP_FILE).exists());
    }

    /// An in-memory bucket registered on a context, and the state file in it.
    fn remote_root(bucket: &str) -> (SessionContext, Location, Arc<InMemory>) {
        remote_root_in("s3", bucket)
    }

    /// `InMemory` gives an ETag on a put or a get and never a version, like
    /// a Google Cloud Storage server that sends no generation.
    fn remote_root_in(scheme: &str, bucket: &str) -> (SessionContext, Location, Arc<InMemory>) {
        let store = Arc::new(InMemory::new());
        let ctx = SessionContext::new();
        let url = ObjectStoreUrl::parse(format!("{scheme}://{bucket}")).unwrap();
        ctx.register_object_store(url.as_ref(), store.clone());
        let root = Location::parse(Path::new("."), &format!("{scheme}://{bucket}/out")).unwrap();
        (ctx, root, store)
    }

    async fn stored(store: &InMemory) -> State {
        let got = store
            .get(&ObjectPath::from(format!("out/{STATE_FILE}")))
            .await
            .unwrap();
        State::parse(std::str::from_utf8(&got.bytes().await.unwrap()).unwrap()).unwrap()
    }

    fn state_with(name: &str) -> State {
        let mut state = State::default();
        state.record(
            &model(name, "SELECT * FROM orders"),
            inputs("o", 1),
            Map::new(),
        );
        state
    }

    #[tokio::test]
    async fn a_remote_state_is_created_then_updated_by_the_same_run() {
        let (ctx, root, store) = remote_root("state-unit-chain");
        let (mut file, state) = StateFile::open(&ctx, &root, true).await.unwrap();
        assert_eq!(state, State::default());
        file.save(&ctx, &state_with("a")).await.unwrap();
        file.save(&ctx, &state_with("b")).await.unwrap();
        let (_, loaded) = StateFile::open(&ctx, &root, true).await.unwrap();
        assert_eq!(loaded, state_with("b"));
        assert_eq!(stored(&store).await, state_with("b"));
        assert!(!file.warned());
    }

    #[tokio::test]
    async fn a_save_from_a_stale_version_fails_and_keeps_the_other_runs_state() {
        let (ctx, root, store) = remote_root("state-unit-stale");
        let (mut first, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        let (mut second, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        first.save(&ctx, &state_with("first")).await.unwrap();

        // The second run read an absent object, so its create is refused.
        let err = second.save(&ctx, &state_with("second")).await.unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("two runs overlapped"), "{message}");
        assert!(message.contains(STATE_FILE), "{message}");
        assert_eq!(stored(&store).await, state_with("first"));

        // Both read the object now; the one that saves second is stale.
        let (mut a, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        let (mut b, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        a.save(&ctx, &state_with("a")).await.unwrap();
        let err = b.save(&ctx, &state_with("b")).await.unwrap_err();
        assert!(format!("{err:#}").contains("two runs overlapped"));
        assert_eq!(stored(&store).await, state_with("a"));
    }

    #[tokio::test]
    async fn a_reset_remote_state_ignores_the_contents_but_replaces_only_that_version() {
        let (ctx, root, store) = remote_root("state-unit-reset");
        let (mut file, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        file.save(&ctx, &state_with("old")).await.unwrap();
        store
            .put(
                &ObjectPath::from(format!("out/{STATE_FILE}")),
                "not = [toml".into(),
            )
            .await
            .unwrap();

        // Unreadable contents are fine when they are going to be replaced.
        let (mut reset, state) = StateFile::open(&ctx, &root, false).await.unwrap();
        assert_eq!(state, State::default());
        let (mut other, _) = StateFile::open(&ctx, &root, false).await.unwrap();
        reset.save(&ctx, &state_with("new")).await.unwrap();
        let err = other.save(&ctx, &state_with("late")).await.unwrap_err();
        assert!(format!("{err:#}").contains("two runs overlapped"));
        assert_eq!(stored(&store).await, state_with("new"));
    }

    #[tokio::test]
    async fn gcs_without_a_generation_falls_back_to_plain_puts_with_one_warning() {
        let (ctx, root, store) = remote_root_in("gs", "state-unit-gcs-plain");
        let (mut file, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        // Created with an ETag only: the head after the put finds no generation.
        file.save(&ctx, &state_with("a")).await.unwrap();
        assert!(!file.conditional());
        assert!(!file.warned());
        file.save(&ctx, &state_with("b")).await.unwrap();
        file.save(&ctx, &state_with("c")).await.unwrap();
        assert!(file.warned());
        assert_eq!(stored(&store).await, state_with("c"));

        // An existing object read without a generation is not conditional either.
        let (reopened, loaded) = StateFile::open(&ctx, &root, true).await.unwrap();
        assert!(!reopened.conditional());
        assert_eq!(loaded, state_with("c"));
    }

    #[tokio::test]
    async fn an_etag_without_a_version_is_enough_off_gcs() {
        let (ctx, root, _) = remote_root_in("az", "state-unit-az-etag");
        let (mut file, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        file.save(&ctx, &state_with("a")).await.unwrap();
        assert!(file.conditional());
        file.save(&ctx, &state_with("b")).await.unwrap();
        assert!(!file.warned());
    }

    #[tokio::test]
    async fn gcs_needs_the_generation_to_stay_conditional() {
        let (ctx, root, _) = remote_root_in("gs", "state-unit-gcs-version");
        let (mut file, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        file.remember(Some("\"1\"".into()), Some("17".into()));
        assert!(file.conditional());
        file.remember(Some("\"2\"".into()), None);
        assert!(!file.conditional());
    }

    #[tokio::test]
    async fn an_object_other_than_the_one_just_written_is_an_overlap_on_gcs() {
        let (ctx, root, store) = remote_root_in("gs", "state-unit-gcs-overlap");
        let (mut file, _) = StateFile::open(&ctx, &root, true).await.unwrap();
        file.save(&ctx, &state_with("mine")).await.unwrap();
        let key = ObjectPath::from(format!("out/{STATE_FILE}"));
        let current: Arc<dyn ObjectStore> = store.clone();
        let current_tag = current.head(&key).await.unwrap().e_tag;

        // The put reported the ETag of the current object: nothing in between.
        let put = |e_tag: Option<String>| PutResult {
            e_tag,
            version: None,
            extensions: Default::default(),
        };
        let kept = file
            .version_after_put(&current, &key, put(current_tag))
            .await
            .unwrap();
        assert_eq!(kept.1, None);

        // The put reported another ETag: another run wrote after it.
        let err = file
            .version_after_put(&current, &key, put(Some("\"older\"".into())))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("two runs overlapped"), "{message}");
        assert!(message.contains(STATE_FILE), "{message}");

        // The object is gone.
        current.delete(&key).await.unwrap();
        let err = file
            .version_after_put(&current, &key, put(Some("\"x\"".into())))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("removed"), "{err:#}");
    }

    #[tokio::test]
    async fn an_unreadable_remote_state_names_the_file_and_full() {
        let (ctx, root, store) = remote_root("state-unit-unreadable");
        store
            .put(
                &ObjectPath::from(format!("out/{STATE_FILE}")),
                "version = 999\n".into(),
            )
            .await
            .unwrap();
        let message = format!(
            "{:#}",
            StateFile::open(&ctx, &root, true).await.err().unwrap()
        );
        assert!(message.contains(STATE_FILE), "{message}");
        assert!(message.contains("--full"), "{message}");
    }

    #[test]
    fn unreadable_state_names_the_file_and_full() {
        let dir = scratch("unreadable");
        let path = dir.join(STATE_FILE);
        for text in ["not = [toml", "version = 999\n", "models = {}\n"] {
            std::fs::write(&path, text).unwrap();
            let message = format!("{:#}", State::load(&path).unwrap_err());
            assert!(message.contains(STATE_FILE), "{message}");
            assert!(message.contains("--full"), "{message}");
        }
    }
}
