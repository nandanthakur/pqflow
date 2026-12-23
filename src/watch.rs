//! `pqflow run --watch`: poll the project's files and rerun what changed.

use crate::config::Config;
use crate::dag::{Dag, Selector};
use crate::location::Location;
use crate::lock::LockHeld;
use crate::report::ModelStats;
use crate::runner::{self, RunOptions};
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// How often `watch` looks at the files again.
pub const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Modification time and size of every watched file.
pub type Snapshot = BTreeMap<PathBuf, (SystemTime, u64)>;

/// What to rerun after some files changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Changes {
    Nothing,
    /// pqflow.toml changed or a model was deleted: rerun every model.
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
        .iter()
        .filter(|(_, source)| source.database.is_none())
        .filter_map(|(name, source)| {
            let loc = Location::parse(project, &source.path).ok()?;
            Some((name.clone(), loc.local_path()?.to_path_buf()))
        })
        .collect()
}

/// Record a file, or every file under a directory. Missing paths are skipped:
/// a file that disappears shows up as a change.
pub(crate) fn record(path: &Path, snapshot: &mut Snapshot) {
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    if meta.is_dir() {
        for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
            record(&entry.path(), snapshot);
        }
    } else if let Ok(modified) = meta.modified() {
        snapshot.insert(path.to_path_buf(), (modified, meta.len()));
    }
}

/// pqflow.toml, every `models/*.sql` and every local source in `cfg`.
pub fn snapshot(project: &Path, cfg: Option<&Config>) -> Snapshot {
    let mut snapshot = Snapshot::new();
    record(&config_path(project), &mut snapshot);
    let sql_files = std::fs::read_dir(models_dir(project))
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|e| e == "sql"));
    for path in sql_files {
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
        if path.parent() != Some(models.as_path()) {
            continue;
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
    step_with(project, before, jobs, &[]).await
}

/// `step` with `--vars` values, applied over the `[vars]` defaults on every load.
pub async fn step_with(
    project: &Path,
    before: &Snapshot,
    jobs: usize,
    cli_vars: &[String],
) -> (Snapshot, Option<Result<Vec<ModelStats>>>) {
    let loaded = crate::load_project_with(project, cli_vars);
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
        ..RunOptions::default()
    };
    let result = runner::run_with(project, &cfg, &dag, &options).await;
    // Another command holds the output lock: keep the old snapshot so the next poll reruns these changes.
    if matches!(&result, Err(e) if e.downcast_ref::<LockHeld>().is_some()) {
        return (before.clone(), Some(result));
    }
    (after, Some(result))
}

/// Run every model, then rerun what changes, until the process is stopped
/// (Ctrl-C). A failed run prints its error and keeps watching.
pub async fn watch(project: &Path, jobs: usize) -> Result<()> {
    watch_with(project, jobs, &[]).await
}

/// `watch` with `--vars` values.
pub async fn watch_with(project: &Path, jobs: usize, cli_vars: &[String]) -> Result<()> {
    // An empty snapshot makes the first step see every file as new.
    let mut last = Snapshot::new();
    loop {
        let (now, ran) = step_with(project, &last, jobs, cli_vars).await;
        if let Some(result) = ran {
            if let Err(e) = result {
                eprintln!("error: {e:#}");
            }
            println!("watching for changes (Ctrl-C to stop)");
        }
        last = now;
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}
