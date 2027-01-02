//! Where the state is saved between runs: a TOML file in a local `output_dir`, or an object at
//! the root of a remote one. A save replaces it whole or not at all, and a remote one that
//! another run has changed stays as it is.

use super::{Published, State};
use crate::events::event::Events;
use crate::storage::location::{Location, Scheme};
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{anyhow, bail, Context, Result};
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::{
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutResult, UpdateVersion,
};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The state file's name. The leading dot keeps it from being any model's
/// `<name>.parquet`, `<name>/` or `.<name>.staging`.
pub const STATE_FILE: &str = ".pqflow-state.toml";

/// Version 2 keeps a hash where version 1 had the list of files.
pub(super) const VERSION: i64 = 2;

/// The oldest version that can be read.
const OLDEST_VERSION: i64 = 1;

/// Where a save is written before it replaces the state file.
const TEMP_FILE: &str = ".pqflow-state.toml.tmp";

/// Where a model was published to, without the output that the table has: `--full` publishes it
/// again.
fn unpublished(published: Published) -> Published {
    Published {
        output: String::new(),
        ..published
    }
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
    /// SQL hashes, where models were published, that the outputs are a sample, and a remote
    /// state's object lists. A state that can't be parsed is then taken as empty, so the first save replaces it.
    pub async fn open(ctx: &SessionContext, root: &Location, read: bool) -> Result<(Self, State)> {
        let opened = Self::read(ctx, root, read).await;
        opened.of_kind(ErrorKind::Storage)
    }

    async fn read(ctx: &SessionContext, root: &Location, read: bool) -> Result<(Self, State)> {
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
                let saved = State::load(path).unwrap_or_default();
                let published = saved.published.into_iter();
                let others = saved.also_published.into_iter();
                let all = |list: Vec<Published>| list.into_iter().map(unpublished).collect();
                State {
                    sql: saved.sql,
                    orphans: saved.orphans,
                    renaming: saved.renaming,
                    sample: saved.sample,
                    published: published.map(|(name, p)| (name, unpublished(p))).collect(),
                    also_published: others.map(|(name, list)| (name, all(list))).collect(),
                    no_longer_published: saved.no_longer_published,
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
        self.put(ctx, state).await.of_kind(ErrorKind::Storage)
    }

    async fn put(&mut self, ctx: &SessionContext, state: &State) -> Result<()> {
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
            Events::of(ctx).warn(format!(
                "the store for {} does not support conditional writes; saving the \
                 run state with a plain put, so overlapping runs are not detected",
                self.location
            ));
        }
        store
            .put(&key, text.into())
            .await
            .with_context(|| format!("writing {}", self.location))?;
        Ok(())
    }

    /// Whether this run gave the warning about a store without conditional puts.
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

    pub(super) fn parse(text: &str) -> Result<Self> {
        let table: toml::Table = text.parse()?;
        match table.get("version").and_then(toml::Value::as_integer) {
            Some(OLDEST_VERSION..=VERSION) => {
                let state = Self {
                    version: VERSION,
                    ..table.try_into()?
                };
                Ok(state.with_vars_of_entries())
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::fingerprint::tests::model;
    use crate::outputs::state::inputs::tests::inputs;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use object_store::memory::InMemory;
    use std::collections::BTreeMap as Map;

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
