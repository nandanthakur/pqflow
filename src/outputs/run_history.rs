//! The last runs, a file for each in `<output_dir>/.runs/`, when `keep_runs` asks for them.
//!
//! A file has a name of its own and is written once, so this needs no lock. It has the kind of an
//! error and not its text: that can quote a value of a row, which the output may mask or erase.
//!
//! Tests: `tests/it/run_history.rs`.

use crate::events::event::Events;
use crate::events::outcomes::{ModelResult, TestResult};
use crate::outputs::snapshot::new_run_id;
use crate::project::loaded::Loaded;
use crate::project::output_paths::output_root;
use crate::project::session::session;
use crate::storage::location::{register_object_stores, Location};
use crate::util::errors::ErrorKind;
use crate::util::requests::in_order;
use crate::util::time::rfc3339_millis;
use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};

/// The dot keeps it from being any model's output.
const FOLDER: &str = ".runs";

/// One `pqflow run` or `pqflow test`. A later version only adds fields, each with a default.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct KeptRun {
    /// That of its snapshots too.
    pub(crate) run_id: String,
    pub(crate) command: String,
    pub(crate) started_at: String,
    pub(crate) elapsed_ms: u64,
    pub(crate) success: bool,
    pub(crate) error_kind: Option<String>,
    pub(crate) sample: Option<String>,
    pub(crate) models: Vec<KeptModel>,
    pub(crate) tests: Vec<KeptTest>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct KeptModel {
    pub(crate) name: String,
    pub(crate) status: String,
    pub(crate) rows: Option<u64>,
    pub(crate) bytes: Option<u64>,
    pub(crate) elapsed_ms: Option<u64>,
    pub(crate) error_kind: Option<String>,
    pub(crate) quarantined: Option<u64>,
    pub(crate) rows_left_out: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct KeptTest {
    pub(crate) kind: String,
    pub(crate) name: String,
    pub(crate) status: String,
    pub(crate) failing_rows: Option<u64>,
}

/// What a command did, for `keep`.
pub(crate) struct Ended<'a> {
    pub(crate) command: &'a str,
    /// `None` for one that has no id, or that stopped before it got one.
    pub(crate) run_id: Option<String>,
    pub(crate) started_at: SystemTime,
    pub(crate) elapsed: Duration,
    pub(crate) error_kind: Option<ErrorKind>,
    pub(crate) sample: Option<&'a str>,
    pub(crate) models: &'a [ModelResult],
    pub(crate) tests: &'a [TestResult],
}

/// The name that a status or a kind has in a results file.
fn named(value: impl Serialize) -> Result<String> {
    let value = serde_json::to_value(value)?;
    Ok(value.as_str().context("it has no name")?.to_string())
}

impl KeptRun {
    fn of(ended: Ended<'_>) -> Result<Self> {
        let models = ended.models.iter().map(|m| {
            Ok(KeptModel {
                name: m.name.clone(),
                status: named(m.status)?,
                rows: m.rows,
                bytes: m.bytes,
                elapsed_ms: m.elapsed_ms,
                error_kind: m.error_kind.map(named).transpose()?,
                quarantined: m.quarantined,
                rows_left_out: m.rows_left_out,
            })
        });
        let tests = ended.tests.iter().map(|t| {
            Ok(KeptTest {
                kind: t.kind.clone(),
                name: t.name.clone(),
                status: named(t.status)?,
                failing_rows: t.failing_rows,
            })
        });
        Ok(Self {
            run_id: ended.run_id.unwrap_or_else(new_run_id),
            command: ended.command.to_string(),
            started_at: rfc3339_millis(ended.started_at),
            elapsed_ms: u64::try_from(ended.elapsed.as_millis()).unwrap_or(u64::MAX),
            success: ended.error_kind.is_none(),
            error_kind: ended.error_kind.map(named).transpose()?,
            sample: ended.sample.map(str::to_string),
            models: models.collect::<Result<_>>()?,
            tests: tests.collect::<Result<_>>()?,
        })
    }
}

/// Write the file of a command that is over, and delete those that are too many. A failure is a
/// warning: what the command did is done.
pub(crate) async fn keep(loaded: &Loaded, ended: Ended<'_>, events: &Events) {
    let most = loaded.config().keep_runs as usize;
    if most == 0 {
        return;
    }
    if let Err(e) = add(loaded, ended, most).await {
        events.warn(format!("not added to the history of runs: {e:#}"));
    }
}

async fn add(loaded: &Loaded, ended: Ended<'_>, most: usize) -> Result<()> {
    let root = output_root(loaded)?;
    let ctx = session()?;
    register_object_stores(&ctx, [&root])?;
    let run = KeptRun::of(ended)?;
    let folder = root.join(FOLDER);
    let file = folder.join(&format!("{}.json", run.run_id));
    let text = serde_json::to_vec(&run)?;
    let writing = || format!("writing {file}");
    match file.local_path() {
        Some(path) => {
            let folder = path.parent().context("it has no folder")?;
            std::fs::create_dir_all(folder).with_context(writing)?;
            // Under another name first, so that nobody reads half of it.
            let staged = path.with_extension("staging");
            std::fs::write(&staged, text).with_context(writing)?;
            std::fs::rename(staged, path).with_context(writing)?;
        }
        None => {
            let (store, key) = file.store(&ctx)?;
            store.put(&key, text.into()).await.with_context(writing)?;
        }
    }
    let files = kept(&ctx, &folder).await?;
    for file in files.iter().rev().skip(most) {
        file.remove(&ctx)
            .await
            .with_context(|| format!("deleting {file}"))?;
    }
    Ok(())
}

/// The files, oldest first, as a run id starts with its time.
async fn kept(ctx: &SessionContext, folder: &Location) -> Result<Vec<Location>> {
    let mut files = folder.files(ctx).await?;
    files.retain(|file| file.url().ends_with(".json"));
    files.sort_by_key(Location::url);
    Ok(files)
}

/// The runs that are kept in the `output_dir` `root`, oldest first.
pub(crate) async fn read(ctx: &SessionContext, root: &Location) -> Result<Vec<KeptRun>> {
    let files = kept(ctx, &root.join(FOLDER)).await?;
    let runs = files.iter().map(|file| async move {
        let reading = || format!("reading {file}");
        let text = match file.local_path() {
            Some(path) => match std::fs::read(path) {
                Ok(text) => text,
                // A run that has just ended has deleted it.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e).with_context(reading),
            },
            None => {
                let (store, key) = file.store(ctx)?;
                match store.get(&key).await {
                    Ok(got) => got.bytes().await.with_context(reading)?.to_vec(),
                    Err(object_store::Error::NotFound { .. }) => return Ok(None),
                    Err(e) => return Err(e).with_context(reading),
                }
            }
        };
        serde_json::from_slice(&text)
            .map(Some)
            .with_context(reading)
    });
    let runs: Vec<Option<KeptRun>> = in_order(runs.collect()).try_collect().await?;
    Ok(runs.into_iter().flatten().collect())
}
