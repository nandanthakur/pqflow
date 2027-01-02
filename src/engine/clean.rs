//! `pqflow clean`: what the models that are gone from the project have left, and the tables that
//! the others aren't published to any more, and removing it.
//!
//! Only what the run state names is removed, as that is what pqflow has made. A table has to
//! have pqflow's mark for that model too, and is reached through a model that still publishes
//! to the same database: the state has no connection in it, which may hold a password.

use crate::engine::publish::{place_id, retain};
use crate::events::event::{Event, Events};
use crate::events::outcomes::{LeftWhat, Leftover};
use crate::outputs::output_lock::with_lock;
use crate::outputs::remote_output::Commits;
use crate::outputs::rename::{delete, delete_keys, left_of};
use crate::outputs::state::{Published, StateFile};
use crate::project::connector::Destination;
use crate::project::loaded::Loaded;
use crate::project::output_paths::output_root;
use crate::project::session::session;
use crate::storage::location::{register_object_stores, Location};
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use std::collections::BTreeSet;

const BY_HAND: &str = "delete it yourself";

/// What is left of each model that is gone, the tables that others had, and the files in `output_dir` that pqflow doesn't
/// know. Changes nothing.
pub(crate) async fn leftovers(loaded: &Loaded, events: &Events) -> Result<Vec<Leftover>> {
    let root = output_root(loaded)?;
    let ctx = context(&root, events)?;
    let commits = open(loaded, &ctx, &root).await?;
    list(loaded, &ctx, &root, &commits).await
}

/// Delete the files of the models that are gone, and with `tables` also drop their tables.
/// Returns what is left then. A table that can't be reached is in it, for the last time.
pub(crate) async fn clean(loaded: &Loaded, tables: bool, events: &Events) -> Result<Vec<Leftover>> {
    let root = output_root(loaded)?;
    let work = clean_locked(loaded, tables, events, &root);
    with_lock(loaded, &root, events, None, work).await
}

fn context(root: &Location, events: &Events) -> Result<SessionContext> {
    let ctx = session()?;
    events.attach(&ctx);
    register_object_stores(&ctx, [root])?;
    Ok(ctx)
}

/// The run state, as a run would have it: a model may have gone since the last one.
async fn open(loaded: &Loaded, ctx: &SessionContext, root: &Location) -> Result<Commits> {
    let (file, mut state) = StateFile::open(ctx, root, true).await?;
    state.check_no_rename()?;
    retain(&mut state, loaded.dag());
    Ok(Commits::new(file, state))
}

async fn clean_locked(
    loaded: &Loaded,
    tables: bool,
    events: &Events,
    root: &Location,
) -> Result<Vec<Leftover>> {
    let ctx = context(root, events)?;
    let commits = open(loaded, &ctx, root).await?;
    // In object storage this fails if a run that overlaps has saved meanwhile, before anything
    // is deleted.
    commits.save(&ctx).await?;
    let (mut failed, mut unreached) = (Vec::new(), Vec::new());
    let removed = |model: &str, what, at: &str| {
        let (model, at) = (model.to_string(), at.to_string());
        events.send(Event::Removed { model, what, at });
    };
    let gone = commits.state().orphans();
    for (model, _) in gone {
        let files = left_of(&ctx, root, &model).await?;
        delete(&ctx, root, &model).await?;
        delete_keys(&ctx, root, &model).await?;
        for file in &files {
            removed(&model, LeftWhat::File, file);
        }
        commits.state().forget_files(&model);
        commits.save(&ctx).await?;
    }
    let left = tables.then(|| left_published(&commits));
    for (model, published) in left.into_iter().flatten() {
        let table = published.table.as_str();
        match reach(loaded, &published) {
            Reach::InUse => {}
            Reach::Not(why) => unreached.push(left_table(&model, table, Some(why))),
            Reach::Through(destination) => {
                let owner = published.owner.as_deref().unwrap_or(&model);
                let dropped = destination.drop_table(loaded.root(), table, owner);
                match dropped.await {
                    Ok(true) => removed(&model, LeftWhat::Table, table),
                    Ok(false) => {}
                    Err(e) => {
                        failed.push(format!("dropping the table {table}: {e:#}"));
                        continue;
                    }
                }
            }
        }
        commits.state().forget_table(&model, &published);
        commits.save(&ctx).await?;
    }
    if !failed.is_empty() {
        bail!("{}", failed.join("\n"));
    }
    let mut left = list(loaded, &ctx, root, &commits).await?;
    left.extend(unreached);
    Ok(left)
}

/// Every table that a model was published to and isn't any more, whether the model is gone or not.
fn left_published(commits: &Commits) -> Vec<(String, Published)> {
    let state = commits.state();
    let left = [state.orphans(), state.no_longer_published()].concat();
    let each = |(model, list): (String, Vec<Published>)| {
        let each = list.into_iter().map(move |table| (model.clone(), table));
        each.collect::<Vec<_>>()
    };
    left.into_iter().flat_map(each).collect()
}

/// How a table that was published can be dropped.
enum Reach<'a> {
    Through(&'a dyn Destination),
    /// Another model publishes to it by now.
    InUse,
    /// It can't, and why.
    Not(String),
}

fn reach<'a>(loaded: &'a Loaded, published: &Published) -> Reach<'a> {
    let models = loaded.dag().models().iter();
    let destinations = models.flat_map(|m| m.publish.iter().map(|p| &*p.destination));
    let destinations: Vec<&dyn Destination> = destinations.collect();
    let Some(place) = &published.place else {
        let why = "an older pqflow published it, and didn't say in which database";
        return Reach::Not(format!("{why}; {BY_HAND}"));
    };
    let is_it = |target: String| place_id(&target) == *place;
    if destinations.iter().any(|d| is_it(d.target())) {
        return Reach::InUse;
    }
    let same_place = |d: &&dyn Destination| d.target_of(&published.table).is_some_and(is_it);
    match destinations.into_iter().find(same_place) {
        Some(destination) => Reach::Through(destination),
        None => Reach::Not(format!(
            "no model publishes to the same database any more, or it is no table of one; {BY_HAND}"
        )),
    }
}

fn left_table(model: &str, table: &str, kept: Option<String>) -> Leftover {
    Leftover {
        model: Some(model.to_string()),
        what: LeftWhat::Table,
        at: table.to_string(),
        kept,
    }
}

async fn list(
    loaded: &Loaded,
    ctx: &SessionContext,
    root: &Location,
    commits: &Commits,
) -> Result<Vec<Leftover>> {
    let gone = commits.state().orphans();
    let mut found = Vec::new();
    for (model, _) in &gone {
        let files = left_of(ctx, root, model).await?;
        found.extend(files.into_iter().map(|at| Leftover {
            model: Some(model.clone()),
            what: LeftWhat::File,
            at,
            kept: None,
        }));
    }
    for (model, published) in left_published(commits) {
        let kept = match reach(loaded, &published) {
            Reach::InUse => continue,
            Reach::Not(why) => Some(why),
            Reach::Through(_) => None,
        };
        found.push(left_table(&model, &published.table, kept));
    }
    let gone: BTreeSet<&str> = gone.iter().map(|(model, _)| model.as_str()).collect();
    for at in outputs(ctx, root).await? {
        let name = at.trim_end_matches('/');
        let name = name.strip_suffix(".parquet").unwrap_or(name);
        if loaded.dag().get(name).is_none() && !gone.contains(name) {
            let why = "the run state doesn't know it, so it may not be from pqflow";
            found.push(Leftover {
                model: None,
                what: LeftWhat::File,
                at,
                kept: Some(format!("{why}; {BY_HAND}")),
            });
        }
    }
    Ok(found)
}

/// Everything right below `root` that could be an output: folders, with a `/` at the end, and
/// Parquet files. What pqflow keeps there for itself starts with a dot.
async fn outputs(ctx: &SessionContext, root: &Location) -> Result<Vec<String>> {
    let mut found = Vec::new();
    match root.local_path() {
        Some(dir) if !dir.is_dir() => {}
        Some(dir) => {
            let reading = || format!("reading {}", dir.display());
            for entry in std::fs::read_dir(dir).with_context(reading)? {
                let path = entry.with_context(reading)?.path();
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                let end = if path.is_dir() { "/" } else { "" };
                found.push(format!("{name}{end}"));
            }
        }
        None => {
            let (store, base) = root.store(ctx)?;
            let listed = store.list_with_delimiter(Some(&base)).await;
            let listed = listed.with_context(|| format!("listing {root}"))?;
            let name =
                |path: &object_store::path::Path| path.filename().unwrap_or_default().to_string();
            found.extend(listed.objects.iter().map(|object| name(&object.location)));
            let folders = listed.common_prefixes.iter();
            found.extend(folders.map(|folder| format!("{}/", name(folder))));
        }
    }
    found.retain(|at| !at.starts_with('.') && (at.ends_with('/') || at.ends_with(".parquet")));
    found.sort();
    Ok(found)
}
