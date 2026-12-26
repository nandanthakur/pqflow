//! `pqflow run --watch`: poll the project's files and rerun what changed.
//!
//! It compares modification times and sizes, which needs no file-watching crate.
//! `step` is one look at the files, so tests need no timing.

use crate::engine::load::load_project_with;
use crate::engine::runner::{self, RunOptions};
use crate::events::event::{Event, Events};
use crate::events::outcomes::ModelStats;
use crate::project::config::Config;
use crate::project::dag::{Dag, Selector};
use crate::storage::location::Location;
use crate::storage::lock::LockHeld;
pub use crate::util::files::Snapshot;
use crate::util::files::{record, sql_files_below};
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How often `watch` looks at the files again.
pub const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// What to rerun after some files changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Changes {
    Nothing,
    /// pqflow.toml changed, a model was deleted or SQL left a subfolder of
    /// `models/`: rerun every model.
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

/// The local file or directory each source reads; remote sources are not watched.
fn source_paths(project: &Path, cfg: &Config) -> BTreeMap<String, PathBuf> {
    cfg.sources
        .files()
        .filter_map(|(name, file)| {
            let loc = Location::parse(project, &file.path).ok()?;
            Some((name.clone(), loc.local_path()?.to_path_buf()))
        })
        .collect()
}

/// pqflow.toml, every `.sql` file under `models/` and every local source in `cfg`.
pub fn snapshot(project: &Path, cfg: Option<&Config>) -> Snapshot {
    let mut snapshot = Snapshot::new();
    record(&config_path(project), &mut snapshot);
    // Subfolders too: SQL in one stops the project from loading until it is moved.
    for path in sql_files_below(&models_dir(project)).unwrap_or_default() {
        record(&path, &mut snapshot);
    }
    for path in cfg
        .map(|c| source_paths(project, c))
        .unwrap_or_default()
        .values()
    {
        record(path, &mut snapshot);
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

/// Which models to rerun, given the files that changed between two snapshots.
/// `cfg` and `dag` describe the project as it is now.
pub fn changes(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    before: &Snapshot,
    after: &Snapshot,
) -> Changes {
    let changed = changed_paths(before, after);
    if changed.is_empty() {
        return Changes::Nothing;
    }
    if changed.contains(config_path(project).as_path()) {
        return Changes::Everything;
    }
    let models = models_dir(project);
    let mut picked = BTreeSet::new();
    for path in &changed {
        if !path.starts_with(&models) || path.extension().is_none_or(|e| e != "sql") {
            continue;
        }
        if path.parent() != Some(models.as_path()) {
            // Moved out of a subfolder: the project didn't load while it was there.
            return Changes::Everything;
        }
        let name = path.file_stem().unwrap_or_default().to_string_lossy();
        if dag.get(&name).is_none() {
            // Deleted: models that read it must be planned again.
            return Changes::Everything;
        }
        picked.insert(name.into_owned());
    }
    for (source, root) in source_paths(project, cfg) {
        if changed.iter().any(|p| p.starts_with(&root)) {
            let readers = dag.models().iter().filter(|m| m.sources.contains(&source));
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
    step_with(project, before, jobs, false, &[], &Events::default()).await
}

/// `step` with `--test`, and with `--vars` values, applied over the `[vars]` defaults on
/// every load.
pub async fn step_with(
    project: &Path,
    before: &Snapshot,
    jobs: usize,
    test: bool,
    cli_vars: &[String],
    events: &Events,
) -> (Snapshot, Option<Result<Vec<ModelStats>>>) {
    let loaded = load_project_with(project, cli_vars, events);
    let after = snapshot(project, loaded.as_ref().ok().map(|(cfg, _)| cfg));
    if changed_paths(before, &after).is_empty() {
        return (after, None);
    }
    let (cfg, dag) = match loaded {
        Ok(project) => project,
        Err(e) => return (after, Some(Err(e))),
    };
    let selected = match changes(project, &cfg, &dag, before, &after) {
        Changes::Nothing => return (after, None),
        Changes::Everything => None,
        Changes::Models(models) => match downstream(&dag, &models) {
            Ok(selected) => Some(selected),
            Err(e) => return (after, Some(Err(e))),
        },
    };
    let options = RunOptions {
        selected: selected.as_ref(),
        jobs,
        test,
        events: events.clone(),
        ..RunOptions::default()
    };
    let result = runner::run_with(project, &cfg, &dag, &options).await;
    // Another command holds the output lock: keep the old snapshot so the next poll reruns these changes.
    if matches!(&result, Err(e) if e.downcast_ref::<LockHeld>().is_some()) {
        return (before.clone(), Some(result));
    }
    (after, Some(result))
}

/// Run every model, then rerun what changes, until the caller stops waiting for it. A
/// failed run reports its error and keeps watching.
pub async fn watch(
    project: &Path,
    jobs: usize,
    test: bool,
    cli_vars: &[String],
    events: &Events,
) -> Result<Infallible> {
    // An empty snapshot makes the first step see every file as new.
    let mut last = Snapshot::new();
    loop {
        let (now, ran) = step_with(project, &last, jobs, test, cli_vars, events).await;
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
