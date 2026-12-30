//! `pqflow run --watch`: poll the project's files and rerun what changed.
//!
//! It compares modification times and sizes, which needs no file-watching crate.
//! `step` is one look at the files, so tests need no timing.

use crate::engine::load::Loading;
use crate::engine::runner::{self, RunOptions};
use crate::events::event::{Event, Events};
use crate::events::outcomes::ModelStats;
use crate::inputs::work::Work;
use crate::project::config::FileSource;
use crate::project::dag::Dag;
use crate::project::loaded::Loaded;
use crate::project::selector::Selector;
use crate::storage::location::Location;
use crate::storage::lock::LockHeld;
pub use crate::util::files::Snapshot;
use crate::util::files::{in_hidden_folder, record, shown_in, sql_files_below};
use anyhow::Result;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How often `watch` looks at the files again.
pub const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// What to rerun after some files changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Changes {
    Nothing,
    /// pqflow.toml changed or a `.sql` file was deleted: rerun every model.
    Everything,
    /// These models and everything downstream of them.
    Models(BTreeSet<String>),
}

fn config_path(project: &Path) -> PathBuf {
    project.join("pqflow.toml")
}

fn models_dir(project: &Path) -> PathBuf {
    project.join("models")
}

/// Each source with its local file or directory; remote sources are not watched.
fn local_sources(loaded: &Loaded) -> Vec<(&String, &FileSource, PathBuf)> {
    loaded
        .config()
        .sources
        .files()
        .filter_map(|(name, file)| {
            let loc = Location::parse(loaded.root(), &file.path).ok()?;
            Some((name, file, loc.local_path()?.to_path_buf()))
        })
        .collect()
}

/// pqflow.toml, every `.sql` file under `models/` and every local source of `loaded`.
pub fn snapshot(project: &Path, loaded: Option<&Loaded>) -> Snapshot {
    let mut snapshot = Snapshot::new();
    record(&config_path(project), &mut snapshot);
    for path in sql_files_below(&models_dir(project)).unwrap_or_default() {
        record(&path, &mut snapshot);
    }
    for (_, _, path) in loaded.map(local_sources).unwrap_or_default() {
        record(&path, &mut snapshot);
    }
    snapshot
}

/// Paths added, removed or modified between two snapshots.
fn changed_paths<'a>(before: &'a Snapshot, after: &'a Snapshot) -> BTreeSet<&'a Path> {
    let removed = before.keys().filter(|p| !after.contains_key(*p));
    let added_or_modified = after
        .iter()
        .filter(|(p, stamp)| before.get(*p) != Some(stamp))
        .map(|(p, _)| p);
    removed
        .chain(added_or_modified)
        .map(PathBuf::as_path)
        .collect()
}

/// Where models were and where they are now, for each that only went to another folder: the
/// same file name, time and size. One from a hidden folder is new, as the project didn't load
/// while it was there.
fn moved_files<'a>(
    project: &Path,
    before: &'a Snapshot,
    after: &'a Snapshot,
) -> BTreeSet<&'a Path> {
    let models = models_dir(project);
    let only_in = |here: &'a Snapshot, there: &'a Snapshot| {
        here.iter()
            .filter(move |(path, _)| !there.contains_key(*path))
            .filter(|(path, _)| path.starts_with(&models) && !in_hidden_folder(project, path))
            .collect::<Vec<_>>()
    };
    let added = only_in(after, before);
    let mut moved = BTreeSet::new();
    for (from, stamp) in only_in(before, after) {
        let same =
            |(to, now): &&(&'a PathBuf, _)| to.file_name() == from.file_name() && *now == stamp;
        if let Some((to, _)) = added.iter().find(same) {
            moved.extend([from.as_path(), to.as_path()]);
        }
    }
    moved
}

/// Which models to rerun, given the files that changed between two snapshots.
/// `loaded` is the project as it is now.
pub fn changes(loaded: &Loaded, before: &Snapshot, after: &Snapshot) -> Changes {
    let moved = moved_files(loaded.root(), before, after);
    let mut changed = changed_paths(before, after);
    changed.retain(|path| !moved.contains(path));
    if changed.is_empty() {
        return Changes::Nothing;
    }
    if changed.contains(config_path(loaded.root()).as_path()) {
        return Changes::Everything;
    }
    let models = models_dir(loaded.root());
    let mut picked = BTreeSet::new();
    for path in &changed {
        if !path.starts_with(&models) || path.extension().is_none_or(|e| e != "sql") {
            continue;
        }
        if !after.contains_key(*path) {
            // Models that read it must be planned again. If another file has its name, the
            // project didn't load while there were two.
            return Changes::Everything;
        }
        let name = path.file_stem().unwrap_or_default().to_string_lossy();
        picked.insert(name.into_owned());
    }
    for (source, file, root) in local_sources(loaded) {
        let mut below = changed.iter().filter(|path| path.starts_with(&root));
        if below.any(|path| file.reads(&shown_in(&root, path))) {
            let readers = loaded
                .dag()
                .models()
                .iter()
                .filter(|m| m.sources.contains(source));
            picked.extend(readers.map(|m| m.name.clone()));
        }
    }
    if picked.is_empty() {
        Changes::Nothing
    } else {
        Changes::Models(picked)
    }
}

/// The given models and everything downstream of them.
fn downstream(dag: &Dag, models: &BTreeSet<String>) -> Result<BTreeSet<String>> {
    let mut selected = BTreeSet::new();
    for name in models {
        selected.extend(dag.select(&format!("{name}+").parse::<Selector>()?)?);
    }
    Ok(selected)
}

/// Load the project and rerun what changed since `before`. Returns the new
/// snapshot (to compare the next poll against) and, if anything ran, its result.
pub async fn step(
    project: &Path,
    before: &Snapshot,
    jobs: usize,
) -> (Snapshot, Option<Result<Vec<ModelStats>>>) {
    step_with(&Loading::of(project), before, jobs, false).await
}

/// `step` with `--test`, and with all that a project can be loaded from.
pub async fn step_with(
    loading: &Loading,
    before: &Snapshot,
    jobs: usize,
    test: bool,
) -> (Snapshot, Option<Result<Vec<ModelStats>>>) {
    let project = loading.files.root();
    // This look at the files happens every second, so its warnings are for a change only.
    let quiet = Loading {
        events: Events::default(),
        ..loading.clone()
    };
    let after = snapshot(project, quiet.load().ok().as_ref());
    if changed_paths(before, &after).is_empty() {
        return (after, None);
    }
    let loaded = match loading.load() {
        Ok(loaded) => loaded,
        Err(e) => return (after, Some(Err(e))),
    };
    let selected = match changes(&loaded, before, &after) {
        Changes::Nothing => return (after, None),
        Changes::Everything => None,
        Changes::Models(models) => match downstream(loaded.dag(), &models) {
            Ok(selected) => Some(selected),
            Err(e) => return (after, Some(Err(e))),
        },
    };
    let options = RunOptions {
        selected: selected.as_ref(),
        jobs,
        test,
        events: loading.events.clone(),
        ..RunOptions::default()
    };
    let result = runner::run_with(&Work::on(&loaded), &options).await;
    // Another command holds the output lock: keep the old snapshot so the next poll reruns these changes.
    if matches!(&result, Err(e) if e.downcast_ref::<LockHeld>().is_some()) {
        return (before.clone(), Some(result));
    }
    (after, Some(result))
}

/// Run every model, then rerun what changes, until the caller stops waiting for it. A
/// failed run reports its error and keeps watching.
pub async fn watch(loading: &Loading, jobs: usize, test: bool) -> Result<Infallible> {
    let events = &loading.events;
    // An empty snapshot makes the first step see every file as new.
    let mut last = Snapshot::new();
    loop {
        let (now, ran) = step_with(loading, &last, jobs, test).await;
        if let Some(result) = ran {
            if let Err(e) = result {
                events.send(Event::RunFailed {
                    error: format!("{e:#}"),
                });
            }
            events.send(Event::Watching);
        }
        last = now;
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}
