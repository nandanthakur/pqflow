//! What `pqflow run` remembers between runs, so it can skip a model whose
//! definition and inputs have not changed. The state is a TOML file in a local
//! `output_dir`; modification time and size are the only change signals.

use crate::config::{Config, SourceFormat};
use crate::dag::{Dag, Model};
use crate::location::Location;
use crate::runner::model_output;
use crate::settings::ParquetWrite;
use crate::watch::{record, Snapshot};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// The state file's name. The leading dot keeps it from being any model's
/// `<name>.parquet`, `<name>/` or `.<name>.staging`.
pub const STATE_FILE: &str = ".pqflow-state.toml";

const VERSION: i64 = 1;

/// Where a save is written before it replaces the state file.
const TEMP_FILE: &str = ".pqflow-state.toml.tmp";

/// Modification time and size of a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Stamp {
    secs: u64,
    nanos: u32,
    size: u64,
}

/// Every file under a path, by path text.
type Files = BTreeMap<String, Stamp>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SourceInput {
    /// The path as written in `pqflow.toml`.
    path: String,
    /// Absent in state written before M27, which only read Parquet.
    #[serde(default)]
    format: SourceFormat,
    files: Files,
}

/// What a model read: its sources (through views too) and the outputs of the
/// models it reads.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inputs {
    #[serde(default)]
    sources: BTreeMap<String, SourceInput>,
    #[serde(default)]
    models: BTreeMap<String, Files>,
    /// An input lives on remote storage, where nothing is measured: never up to date.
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
}

impl Default for State {
    fn default() -> Self {
        Self {
            version: VERSION,
            models: BTreeMap::new(),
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
        Self::parse(&text).with_context(|| {
            format!(
                "{} cannot be used; run `pqflow run --full` once, or delete the file, to rebuild everything",
                path.display()
            )
        })
    }

    fn parse(text: &str) -> Result<Self> {
        let table: toml::Table = text.parse()?;
        match table.get("version").and_then(toml::Value::as_integer) {
            Some(VERSION) => Ok(table.try_into()?),
            Some(other) => bail!("it has version {other}, but this pqflow reads version {VERSION}"),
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

    /// Drop the entries of models that no longer exist.
    pub fn retain_models(&mut self, dag: &Dag) {
        self.models.retain(|name, _| dag.get(name).is_some());
    }
}

fn canonical_vars(model: &Model) -> BTreeMap<String, String> {
    model
        .needed_vars
        .iter()
        .map(|(k, v)| (k.clone(), v.canonical()))
        .collect()
}

/// A stable text for the parts of a model's definition that decide its output.
/// A hash that differs between Rust versions only causes one rebuild.
fn fingerprint(model: &Model) -> String {
    let mut hasher = DefaultHasher::new();
    let definition = (
        &model.sql,
        &model.partition_by,
        &model.materialization,
        &model.lookback_days,
        &model.refresh,
        &model.target_rows_per_file,
    );
    format!("{definition:?}").hash(&mut hasher);
    // Only when set, so models without these keep their fingerprint.
    if model.parquet != ParquetWrite::default() {
        format!("{:?}", model.parquet).hash(&mut hasher);
    }
    if !model.sort_by.is_empty() {
        format!("{:?}", model.sort_by).hash(&mut hasher);
    }
    if !model.unique_key.is_empty() {
        format!("{:?}", model.unique_key).hash(&mut hasher);
    }
    if !model.needed_vars.is_empty() {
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

/// Measure what `model` reads right now.
pub fn measure(project: &Path, cfg: &Config, dag: &Dag, model: &Model) -> Result<Inputs> {
    let Reads { sources, tables } = reads(dag, model);
    let mut inputs = Inputs::default();
    for name in sources {
        let source = cfg
            .sources
            .get(name)
            .with_context(|| format!("model '{}' reads unknown source '{name}'", model.name))?;
        if source.database.is_some() {
            // Changes inside a database can't be seen from the file's stamp.
            inputs.remote = true;
            continue;
        }
        let text = &source.path;
        let location =
            Location::parse(project, text).with_context(|| format!("source '{name}'"))?;
        match location.local_path() {
            Some(path) => {
                let input = SourceInput {
                    path: text.clone(),
                    format: source.format,
                    files: stamps(path),
                };
                inputs.sources.insert(name.to_string(), input);
            }
            None => inputs.remote = true,
        }
    }
    for (name, table) in tables {
        match model_output(project, cfg, table)?.local_path() {
            Some(path) => {
                inputs.models.insert(name.to_string(), stamps(path));
            }
            None => inputs.remote = true,
        }
    }
    Ok(inputs)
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
            };
            (path.to_string_lossy().into_owned(), stamp)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap as Map;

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

    #[test]
    fn a_parquet_option_changes_the_fingerprint() {
        let plain = model("m", "SELECT 1 FROM orders");
        let mut tuned = plain.clone();
        tuned.parquet.compression = Some("snappy".parse().unwrap());
        assert_ne!(fingerprint(&plain), fingerprint(&tuned));
    }

    fn inputs(path: &str, size: u64) -> Inputs {
        let stamp = Stamp {
            secs: 1,
            nanos: 2,
            size,
        };
        Inputs {
            sources: Map::from([(
                "orders".to_string(),
                SourceInput {
                    path: path.to_string(),
                    format: SourceFormat::Parquet,
                    files: Map::from([("data/orders.parquet".to_string(), stamp)]),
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
