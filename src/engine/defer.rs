//! `run --defer <output_dir>`: trying a change without building the models that it doesn't touch.
//! Those are read from the `output_dir` of another run, such as that of production, where nothing
//! is ever written.
//!
//! What is read from there is decided before the run starts, which then sees a project whose
//! outputs are partly elsewhere (`Loaded::elsewhere`) and runs the other models. A model is read
//! from there if it isn't built here, and
//!
//! - it isn't selected, also if it was built with other SQL there, which is worth a warning; or
//! - no model is selected by name, and it and all that it reads are defined as they were there.
//!
//! The data isn't compared: a source that has changed since is for the run over there to read.

use crate::events::event::{Event, Events};
use crate::inputs::sources::output_context;
use crate::outputs::output::Output;
use crate::outputs::state::{read_saved, State};
use crate::project::dag::{reads, Model};
use crate::project::loaded::{Elsewhere, Loaded};
use crate::project::output_paths::{output_in, output_root};
use crate::project::settings::Materialization;
use crate::storage::location::{register_object_stores, Location};
use crate::util::requests::in_order;
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use std::collections::{BTreeMap, BTreeSet};

/// What the run was asked to build.
pub(crate) struct Asked<'a> {
    /// All models when `None`.
    pub(crate) selected: Option<&'a BTreeSet<String>>,
    pub(crate) full: bool,
    pub(crate) full_refresh: bool,
}

impl Asked<'_> {
    fn selects(&self, name: &str) -> bool {
        self.selected.is_none_or(|s| s.contains(name))
    }

    /// Whether `model` is built even if nothing about it has changed.
    fn insists_on(&self, model: &Model) -> bool {
        let is_incremental = matches!(model.materialization, Materialization::Incremental { .. });
        let is_refreshed = self.full_refresh && is_incremental && model.full_refresh;
        self.full || is_refreshed || self.selected.is_some()
    }
}

/// The project with the outputs that are read from `from`, and the models that are left to run.
pub(crate) async fn defer(
    loaded: &Loaded,
    from: &str,
    asked: &Asked<'_>,
    events: &Events,
) -> Result<(Loaded, BTreeSet<String>)> {
    let (root, there) = (
        output_root(loaded)?,
        place(loaded, from, &format!("--defer {from}"))?,
    );
    let ctx = output_context(loaded, None)?;
    register_object_stores(&ctx, [&there])?;
    let here = read_saved(&ctx, &root).await?;
    let over_there = read_saved(&ctx, &there).await;
    let over_there = over_there.with_context(|| format!("--defer {from}"))?;
    if over_there == State::default() {
        bail!(
            "--defer {from}: there is no run state in {from}, so no run has built anything there"
        );
    }
    if let Some(length) = &over_there.sample {
        bail!("--defer {from}: {from} has a sample of {length}, made by `run --sample`");
    }
    let tables = loaded.dag().models().iter().filter(|m| m.has_output());
    let only_there = tables.map(|model| {
        let listed = over_there.output_list(&model.name).map(<[_]>::to_vec);
        let output = Output::new(model, output_in(&there, model), listed.clone());
        is_only_there(&ctx, loaded, &here, output, listed)
    });
    let found: Vec<_> = in_order(only_there.collect()).try_collect().await?;

    let (mut elsewhere, mut to_run) = (BTreeMap::new(), BTreeSet::new());
    let mut found: BTreeMap<String, Elsewhere> = found.into_iter().flatten().collect();
    for model in loaded.dag().models() {
        let name = &model.name;
        let is_selected = asked.selects(name);
        let is_read_there = match found.contains_key(name) {
            false => false,
            true if !is_selected => true,
            true => {
                let read = reads(loaded.dag(), model).tables;
                !asked.insists_on(model)
                    && over_there.is_built_as(loaded.dag(), model)
                    && read.keys().all(|table| elsewhere.contains_key(*table))
            }
        };
        if is_read_there {
            elsewhere.extend(found.remove_entry(name));
        } else if is_selected {
            to_run.insert(name.clone());
        }
    }
    report(
        loaded,
        from,
        asked,
        &over_there,
        &elsewhere,
        &to_run,
        events,
    );
    Ok((loaded.with_outputs_of(elsewhere), to_run))
}

/// The folder `from`, which has to be apart from that of the project. An error names it `said`.
pub(crate) fn place(loaded: &Loaded, from: &str, said: &str) -> Result<Location> {
    let there = Location::parse(loaded.root(), from).with_context(|| said.to_string())?;
    let (own, other) = (output_root(loaded)?.resolved(), there.resolved());
    if own == other {
        bail!(
            "{said} is the output_dir of this project; set output_dir to a folder of your own, \
             and name the other one"
        );
    }
    if own.meets(&other) {
        bail!("{said} overlaps output_dir; the two have to be apart");
    }
    Ok(there)
}

/// The name and the place of `output` if it is built there and not here.
async fn is_only_there(
    ctx: &SessionContext,
    loaded: &Loaded,
    here: &State,
    output: Output<'_>,
    listed: Option<Vec<String>>,
) -> Result<Option<(String, Elsewhere)>> {
    let own = Output::saved(loaded, here, output.model)?;
    if own.is_built(ctx).await? || !output.is_built(ctx).await? {
        return Ok(None);
    }
    let location = output.location;
    Ok(Some((
        output.model.name.clone(),
        Elsewhere { location, listed },
    )))
}

/// Tell which models are read from there, but for those that the run has no use for.
fn report(
    loaded: &Loaded,
    from: &str,
    asked: &Asked<'_>,
    over_there: &State,
    elsewhere: &BTreeMap<String, Elsewhere>,
    to_run: &BTreeSet<String>,
    events: &Events,
) {
    let models = loaded.dag().models().iter();
    let run = models.clone().filter(|m| to_run.contains(&m.name));
    let read: BTreeSet<&str> = run
        .flat_map(|m| reads(loaded.dag(), m).tables.into_keys())
        .collect();
    let mut names = Vec::new();
    for model in models.filter(|m| elsewhere.contains_key(&m.name)) {
        let name = &model.name;
        if !asked.selects(name) && !read.contains(name.as_str()) {
            continue;
        }
        if !over_there.is_built_as(loaded.dag(), model) {
            events.warn(format!(
                "'{name}' is read from {from}, where it was built with other SQL or settings \
                 than it has here; select it too to build it"
            ));
        }
        names.push(name.clone());
    }
    if !names.is_empty() {
        events.send(Event::Deferred {
            models: names,
            from: from.to_string(),
        });
    }
}
