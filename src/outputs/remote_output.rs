//! Directory outputs in remote storage. Object stores cannot rename a
//! directory, so a replacement is made safe by the run state instead: it
//! records the exact objects of each directory output (`State::output_list`),
//! readers read only those, and the state save is the moment the output
//! changes. A replacement uploads the new objects under fresh names, saves the
//! state naming them, then deletes the old ones, so a run that dies in between
//! leaves the old rows or the new rows, never a mix. The uploads overlap, and so
//! do the deletes, but each of the three steps ends before the next begins.

use crate::events::event::Events;
use crate::outputs::output_types::mixed_text_schema;
use crate::outputs::partition_types::{self, OutputFile};
use crate::outputs::state::{State, StateFile};
use crate::project::dag::Model;
use crate::project::output_paths::output_url;
use crate::storage::location::Location;
use crate::storage::object_copy;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{bail, Context, Result};
use datafusion::datasource::file_format::options::ReadOptions;
use datafusion::datasource::listing::{ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const PREFIX: &str = "pqflow-";
const SUFFIX: &str = ".parquet";

/// The name of the `n`th object a write of run `run_id` uploads. A name is
/// never used by another write: run ids never repeat.
pub fn object_name(run_id: &str, n: usize) -> String {
    format!("{PREFIX}{run_id}-{n}{SUFFIX}")
}

/// The run id in the name of an object pqflow uploaded, from its path.
fn run_of(path: &str) -> Option<&str> {
    let file = path.rsplit('/').next()?;
    let (run, n) = file
        .strip_prefix(PREFIX)?
        .strip_suffix(SUFFIX)?
        .rsplit_once('-')?;
    let is_run_id = !run.is_empty() && run.chars().all(|c| c.is_ascii_digit() || c == 'T');
    let is_count = !n.is_empty() && n.chars().all(|c| c.is_ascii_digit());
    (is_run_id && is_count).then_some(run)
}

/// Whether the last part of `path` is a name `object_name` gives. The one
/// definition of what is pqflow's own to delete under an output.
pub fn is_pqflow_object(path: &str) -> bool {
    run_of(path).is_some()
}

/// A point at which a test makes the run fail, to look at the outputs and the state
/// as a crash there would leave them. It is a field of `RunOptions` for tests only;
/// nothing in the config, the command line or the environment sets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// The first models to build are known, and their inputs measured.
    BeforeBuild,
    /// The saved state no longer has those models, if it is a remote one.
    AfterForget,
    /// A new output is tested; the old one is still in place.
    AfterDeciding,
    /// A model's new rows in quarantine are in place; its output is still the old one.
    AfterQuarantine,
    /// The snapshots with erased keys are deleted; the output still has these keys.
    AfterErase,
    /// A model is built; the state doesn't say so yet.
    AfterBuild,
    /// The state says that a model is built; its tests and its publish are still to come.
    AfterSave,
    /// A model is published; the state doesn't say so yet.
    AfterPublish,
    // The ones below are in a write to a remote directory.
    /// The new objects are uploaded; the state does not name them yet.
    AfterUpload,
    /// The state names the new objects; no old object is deleted yet.
    AfterStateSave,
    /// This many old objects are deleted.
    AfterDeletes(usize),
}

#[derive(Debug)]
struct Stopped(Stop);

impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stopped {:?} on request", self.0)
    }
}

impl std::error::Error for Stopped {}

/// Whether `e` is the failure of a `Stop`, after which nothing is cleaned up.
pub(crate) fn is_stop(e: &anyhow::Error) -> bool {
    e.is::<Stopped>()
}

pub(crate) fn stop_at(stop: Option<Stop>, at: Stop) -> Result<()> {
    match stop {
        Some(stop) if stop == at => Err(Stopped(at).into()),
        _ => Ok(()),
    }
}

/// The one copy of the run state, and its file. The run changes it, and so do the models
/// that save it while they write. Each save writes the whole state as it is by then, one
/// at a time.
#[derive(Clone)]
pub(crate) struct Commits(Arc<Shared>);

struct Shared {
    state: Mutex<State>,
    /// Held for as long as a save takes.
    file: tokio::sync::Mutex<Saved>,
}

struct Saved {
    file: StateFile,
    /// What the file holds; `None` when it has to be written whatever it holds.
    state: Option<State>,
}

impl Saved {
    async fn save(&mut self, ctx: &SessionContext, state: State) -> Result<()> {
        self.file.save(ctx, &state).await?;
        self.state = Some(state);
        Ok(())
    }
}

impl Commits {
    /// `state` as it was read from `file`.
    pub(crate) fn new(file: StateFile, state: State) -> Self {
        let saved = Some(state.clone());
        Self::with(file, state, saved)
    }

    /// `state` in place of what `file` holds.
    pub(crate) fn replacing(file: StateFile, state: State) -> Self {
        Self::with(file, state, None)
    }

    fn with(file: StateFile, state: State, saved: Option<State>) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::new(state),
            file: tokio::sync::Mutex::new(Saved { file, state: saved }),
        }))
    }

    /// The state, to read or to change. Let go of it before the next `await`.
    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) async fn save(&self, ctx: &SessionContext) -> Result<()> {
        let mut saved = self.0.file.lock().await;
        let state = self.state().clone();
        saved.save(ctx, state).await
    }

    /// `save`, unless the file holds this state already.
    pub(crate) async fn save_if_changed(&self, ctx: &SessionContext) -> Result<()> {
        let mut saved = self.0.file.lock().await;
        let state = self.state().clone();
        match saved.state.as_ref() == Some(&state) {
            true => Ok(()),
            false => saved.save(ctx, state).await,
        }
    }

    /// The recorded objects of `name`'s output, if it has a list.
    pub(crate) fn list(&self, name: &str) -> Option<Vec<String>> {
        self.state().output_list(name).map(<[_]>::to_vec)
    }

    /// Record `list` for `name` and save the state. A save that fails leaves
    /// the list as it was.
    async fn set(&self, ctx: &SessionContext, name: &str, list: Vec<String>) -> Result<()> {
        let mut saved = self.0.file.lock().await;
        let mut state = self.state().clone();
        state.set_output_list(name, list.clone());
        saved.save(ctx, state).await?;
        self.state().set_output_list(name, list);
        Ok(())
    }
}

/// One model's write to its remote directory output, from before anything
/// changes until the staged rows replace what they should.
pub(crate) struct Write<'a> {
    ctx: &'a SessionContext,
    model: &'a Model,
    out: &'a Location,
    staging: Location,
    run_id: &'a str,
    commits: &'a Commits,
    stop: Option<Stop>,
    /// The output's recorded objects that are there, before the write.
    list: Vec<String>,
}

impl<'a> Write<'a> {
    /// Settle what the output holds. With a recorded list, the objects a dead
    /// run uploaded and never recorded are deleted. Without one (a first
    /// build, or an output an older pqflow wrote) every `.parquet` object
    /// there is recorded now, so that a crash during this write leaves
    /// readers those. The state must already be this run's: an overlapping
    /// run's upload looks like a leftover, and the conditional save is what
    /// makes that run fail.
    pub(crate) async fn begin(
        ctx: &'a SessionContext,
        model: &'a Model,
        out: &'a Location,
        staging: Location,
        run_id: &'a str,
        commits: &'a Commits,
        stop: Option<Stop>,
    ) -> Result<Self> {
        let there = objects(ctx, out).await?;
        let list = match commits.list(&model.name) {
            Some(list) => {
                let (listed, others): (Vec<_>, Vec<_>) =
                    there.into_iter().partition(|(path, _)| list.contains(path));
                let leftovers = others.iter().filter(|(path, _)| is_pqflow_object(path));
                let deletes = leftovers.map(|(path, _)| delete(ctx, out, path));
                object_copy::at_once(deletes.collect())
                    .await
                    .with_context(|| format!("removing a leftover of model '{}'", model.name))?;
                paths(listed)
            }
            None => {
                let list: Vec<String> = paths(there)
                    .into_iter()
                    .filter(|path| path.ends_with(SUFFIX))
                    .collect();
                commits.set(ctx, &model.name, list.clone()).await?;
                list
            }
        };
        Ok(Self {
            ctx,
            model,
            out,
            staging,
            run_id,
            commits,
            stop,
            list,
        })
    }

    pub(crate) fn list(&self) -> &[String] {
        &self.list
    }

    /// Put the objects under `staged` in place of the recorded ones that `replaced`
    /// picks: upload them under new names, save the state naming them (the
    /// output changes here, all at once), then delete the replaced objects and
    /// all of the staging. An object that was never recorded is not pqflow's and stays.
    pub(crate) async fn commit(
        &self,
        staged: &Location,
        replaced: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let (mut old, mut kept): (Vec<String>, Vec<String>) =
            self.list.iter().cloned().partition(|path| replaced(path));
        // An older pqflow gave the files of all partitions one name, and a
        // reader picks files by name (`listed_table`): one that stays must
        // not share its name with one that goes, so it is renamed.
        let going: BTreeSet<String> = old
            .iter()
            .filter(|path| !is_pqflow_object(path))
            .map(|path| file_name(path).to_string())
            .collect();
        let (renamed, stay) = kept
            .into_iter()
            .partition(|path| going.contains(file_name(path)));
        kept = stay;

        let mut uploads = paths(objects(self.ctx, staged).await?)
            .into_iter()
            .map(|path| (staged, path))
            .collect::<Vec<_>>();
        uploads.extend(renamed.iter().map(|path| (self.out, path.clone())));
        old.extend(renamed);
        if uploads.is_empty() && old.is_empty() {
            return Ok(());
        }
        let mut copies = Vec::with_capacity(uploads.len());
        for (n, (from, path)) in uploads.iter().enumerate() {
            let name = object_name(self.run_id, n + 1);
            let target = match path.rsplit_once('/') {
                Some((directory, _)) => format!("{directory}/{name}"),
                None => name,
            };
            let (_, from) = object(self.ctx, from, path)?;
            let (_, to) = object(self.ctx, self.out, &target)?;
            copies.push((from, to));
            kept.push(target);
        }
        let (store, _) = self.out.store(self.ctx)?;
        object_copy::copy_all(&store, &copies, &Events::of(self.ctx))
            .await
            .with_context(|| format!("uploading the output of model '{}'", self.model.name))
            .of_kind(ErrorKind::Storage)?;
        stop_at(self.stop, Stop::AfterUpload)?;
        kept.sort();
        self.commits.set(self.ctx, &self.model.name, kept).await?;
        stop_at(self.stop, Stop::AfterStateSave)?;
        let count = match self.stop {
            Some(Stop::AfterDeletes(n)) => n.min(old.len()),
            _ => old.len(),
        };
        let deletes = old.iter().map(|path| delete(self.ctx, self.out, path));
        object_copy::at_once(deletes.take(count).collect()).await?;
        stop_at(self.stop, Stop::AfterDeletes(count))?;
        self.staging.remove(self.ctx).await
    }

    /// `commit` in place of the whole output. `root` may hold the model's
    /// other layout, a single file, which goes too.
    pub(crate) async fn replace(&self, staged: &Location, root: &Location) -> Result<()> {
        self.commit(staged, |_| true).await?;
        root.join(&format!("{}.parquet", self.model.name))
            .remove(self.ctx)
            .await
    }
}

/// The store and full path of the object at `path` in `directory`. `path` is
/// as the store lists it, so a partition value is already percent-encoded.
pub(crate) fn object(
    ctx: &SessionContext,
    directory: &Location,
    path: &str,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
    let (store, base) = directory.store(ctx)?;
    Ok((store, ObjectPath::parse(format!("{base}/{path}"))?))
}

/// Delete one object; one that is already gone is no error.
async fn delete(ctx: &SessionContext, directory: &Location, path: &str) -> Result<()> {
    let (store, key) = object(ctx, directory, path)?;
    match store.delete(&key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e)
            .with_context(|| format!("deleting {key} in {directory}"))
            .of_kind(ErrorKind::Storage),
    }
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn paths(objects: Vec<(String, ObjectMeta)>) -> Vec<String> {
    objects.into_iter().map(|(path, _)| path).collect()
}

/// Every object under `directory`, by its path relative to it, sorted.
pub(crate) async fn objects(
    ctx: &SessionContext,
    directory: &Location,
) -> Result<Vec<(String, ObjectMeta)>> {
    let base = format!("{}/", directory.url());
    let mut found: Vec<(String, ObjectMeta)> = directory
        .object_metas(ctx)
        .await?
        .into_iter()
        .filter_map(|(object, meta)| Some((object.url().strip_prefix(&base)?.to_string(), meta)))
        .collect();
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(found)
}

/// The objects on `list` that are there, with their metadata.
pub(crate) async fn listed_objects(
    ctx: &SessionContext,
    out: &Location,
    list: &[String],
) -> Result<Vec<(String, ObjectMeta)>> {
    let mut found = objects(ctx, out).await?;
    let list: BTreeSet<&String> = list.iter().collect();
    found.retain(|(path, _)| list.contains(path));
    Ok(found)
}

/// The globs that match the listed objects of `there` and no other object in
/// it. DataFusion matches a glob against the file name, whatever the partition
/// directory. A run's objects share one glob, unless some of them are off the
/// list (replaced, not deleted yet); a recorded run never adds an object, so
/// the glob stays exact.
fn globs(there: &[(String, ObjectMeta)], list: &BTreeSet<&String>) -> BTreeSet<String> {
    let partial: BTreeSet<&str> = there
        .iter()
        .filter(|(path, _)| !list.contains(path))
        .filter_map(|(path, _)| run_of(path))
        .collect();
    there
        .iter()
        .filter(|(path, _)| list.contains(path))
        .map(|(path, _)| match run_of(path) {
            Some(run) if !partial.contains(run) => format!("{PREFIX}{run}-*{SUFFIX}"),
            _ => escape_glob(file_name(path)),
        })
        .collect()
}

fn escape_glob(name: &str) -> String {
    name.chars()
        .map(|c| match c {
            '*' | '?' | '[' | ']' => format!("[{c}]"),
            c => c.to_string(),
        })
        .collect()
}

/// A table over exactly the objects on `list` in a model's output, with the
/// partition columns read from the paths, as a read by prefix does.
pub(crate) async fn listed_table(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    list: &[String],
) -> Result<Arc<ListingTable>> {
    let there = objects(ctx, out).await?;
    let list: BTreeSet<&String> = list.iter().collect();
    let globs = globs(&there, &list);
    if globs.is_empty() {
        bail!("model '{}' has no objects to read", model.name);
    }
    let prefix = output_url(model, out);
    let urls = globs
        .iter()
        .map(|glob| ListingTableUrl::parse(&prefix)?.with_glob(glob))
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    // From the listing above: DataFusion infers a schema from one URL only.
    let (files, metas): (Vec<OutputFile>, Vec<ObjectMeta>) = there
        .into_iter()
        .filter(|(path, meta)| list.contains(path) && meta.size > 0)
        .map(|(path, meta)| (OutputFile::new(out.join(&path), &meta), meta))
        .unzip();
    let partition_cols = partition_types::of_newest(ctx, model, files).await?;
    let options = ParquetReadOptions::default()
        .table_partition_cols(partition_cols)
        .to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
    let (store, _) = out.store(ctx)?;
    let schema = match options
        .format
        .infer_schema(&ctx.state(), &store, &metas)
        .await
    {
        Ok(schema) => schema,
        Err(e) => match mixed_text_schema(ctx, &prefix).await {
            Some(schema) => Arc::new(schema),
            None => return Err(e.into()),
        },
    };
    let config = ListingTableConfig::new_with_multi_paths(urls)
        .with_listing_options(options)
        .with_schema(schema);
    Ok(Arc::new(ListingTable::try_new(config)?.with_cache(
        ctx.runtime_env().cache_manager.get_file_statistic_cache(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_names_the_writer_gives() {
        for n in [1, 2, 10, 4000] {
            assert!(is_pqflow_object(&object_name("20261209T205543123456", n)));
        }
        assert!(is_pqflow_object(&format!(
            "country=DE/{}",
            object_name("20261209T205543123456", 3)
        )));
    }

    #[test]
    fn rejects_foreign_names() {
        for name in [
            "notes.txt",
            "part-0.parquet",
            "pqflow-x.parquet",
            "pqflow-20261209T205543123456.parquet",
            "pqflow-20261209T205543123456-.parquet",
            "pqflow-20261209T205543123456-1.csv",
            "pqflow--1.parquet",
            "xpqflow-20261209T205543123456-1.parquet",
            ".pqflow-state.toml",
            "country=DE/",
        ] {
            assert!(!is_pqflow_object(name), "{name} is not pqflow's");
        }
    }

    #[test]
    fn a_glob_never_matches_an_object_off_the_list() {
        let object = |path: &str| {
            let meta = ObjectMeta {
                location: path.into(),
                last_modified: Default::default(),
                size: 1,
                e_tag: None,
                version: None,
            };
            (path.to_string(), meta)
        };
        let (a, b) = ("20261209T205543123456", "20261210T205543123456");
        let kept = format!("d=1/{}", object_name(a, 1));
        let replaced = format!("d=2/{}", object_name(a, 2));
        let new = format!("d=2/{}", object_name(b, 1));
        let old = "d=3/x[1].parquet".to_string();
        let there = [&kept, &replaced, &new, &old].map(|path| object(path));
        let of_run = |run: &str| format!("pqflow-{run}-*.parquet");

        let all = [&kept, &replaced, &new, &old].into();
        let escaped = "x[[]1[]].parquet".to_string();
        assert_eq!(
            globs(&there, &all),
            [of_run(a), of_run(b), escaped.clone()].into()
        );
        let list = [&kept, &new, &old].into();
        assert_eq!(
            globs(&there, &list),
            [object_name(a, 1), of_run(b), escaped].into()
        );
    }

    #[test]
    fn names_the_run_of_an_object() {
        assert_eq!(
            run_of("a=1/pqflow-20261209T205543123456-7.parquet"),
            Some("20261209T205543123456")
        );
    }
}
