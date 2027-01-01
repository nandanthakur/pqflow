//! Which models a run will skip, decided once before the first one starts, so that it opens only
//! the sources of the others: opening a folder of CSV or JSON files reads the start of each.
//!
//! It is decided for the whole run because a source that can't be opened has to stop it before
//! anything is built. A model is only skipped if all it reads is, so nothing that the run does
//! changes the answer. The inputs of the others are measured again right before their build,
//! as a file can change until then.

use crate::engine::runner::failures::Failures;
use crate::engine::runner::RunOptions;
use crate::inputs::sources::{self, reads_of, source_locations};
use crate::inputs::work::Work;
use crate::outputs::output::Output;
use crate::outputs::state::{Measured, State};
use crate::project::dag::{clock, reads, Dag, Model};
use crate::project::settings::Materialization;
use crate::storage::location::register_object_stores;
use crate::util::clock::Clock;
use crate::util::time::date;
use anyhow::Result;
use datafusion::prelude::SessionContext;
use std::collections::BTreeSet;

/// Open the sources that the selected models read, but for those that are up to date. Returns
/// the names of these, and with `--keep-going` the sources that can't be opened.
///
/// A selected view is planned by every run, so its sources are always opened. One that isn't
/// selected may not plan without its sources; it is then one of the run's `broken_views`.
pub(super) async fn open_sources<'a>(
    ctx: &SessionContext,
    work: &'a Work<'a>,
    options: &RunOptions<'_>,
    state: &State,
    now: i64,
) -> Result<(BTreeSet<&'a str>, Failures<'a>)> {
    let up_to_date = find(ctx, work, options, state, now).await;
    let models = work.dag().models().iter();
    let tables = reads_of(
        models.filter(|m| options.selects(&m.name) && !up_to_date.contains(m.name.as_str())),
    );
    let mut failures = Failures::default();
    if options.keep_going {
        for (name, e) in sources::open_each(ctx, work, &tables).await {
            failures.add_source(&name, &e);
        }
    } else {
        sources::open(ctx, work, &tables).await?;
    }
    Ok((up_to_date, failures))
}

async fn find<'a>(
    ctx: &SessionContext,
    work: &'a Work<'a>,
    options: &RunOptions<'_>,
    state: &State,
    now: i64,
) -> BTreeSet<&'a str> {
    let dag = work.dag();
    // What needs no look at a file comes first: a listing can be many requests.
    let may_be = |m: &&Model| {
        options.skip_up_to_date
            && options.selects(&m.name)
            && m.has_output()
            && !(options.refreshes(m) && is_incremental(m))
            && state.built_as_defined(m)
            && !state.vars_changed(m)
            && is_of_now(dag, state, now, m)
    };
    let models: Vec<&Model> = dag.models().iter().filter(may_be).collect();
    if register_stores(ctx, work, &models).is_err() {
        // Opening the sources meets it again, and with `--keep-going` only its readers fail.
        return BTreeSet::new();
    }
    let mut measured = Measured::default();
    measured.add(ctx, work, models.iter().copied()).await;
    let mut up_to_date = BTreeSet::new();
    for model in models {
        let mut tables = reads(dag, model).tables.into_keys();
        if tables.any(|t| options.selects(t) && !up_to_date.contains(t)) {
            continue;
        }
        // An error is left to `prepare`, which meets it again and can say whose it is.
        let inputs = measured.inputs(ctx, work, model).await;
        let is_same = inputs.is_ok_and(|inputs| state.is_up_to_date(model, &inputs));
        if is_same && is_built(ctx, work, state, model).await {
            up_to_date.insert(model.name.as_str());
        }
    }
    up_to_date
}

async fn is_built(ctx: &SessionContext, work: &Work<'_>, state: &State, model: &Model) -> bool {
    match Output::saved(work, state, model) {
        Ok(output) => output.is_built(ctx).await.unwrap_or(false),
        Err(_) => false,
    }
}

/// Have `ctx` know where the files are that `models` read, which it otherwise learns when it
/// opens a source.
pub(super) fn register_stores(
    ctx: &SessionContext,
    work: &Work<'_>,
    models: &[&Model],
) -> Result<()> {
    let read = models.iter().flat_map(|m| reads(work.dag(), m).sources);
    let read: BTreeSet<&str> = read.collect();
    let locations = source_locations(work)?;
    let locations = locations
        .iter()
        .filter(|(name, _)| read.contains(name.as_str()));
    register_object_stores(ctx, locations.map(|(_, location)| location))
}

pub(super) fn is_incremental(model: &Model) -> bool {
    matches!(model.materialization, Materialization::Incremental { .. })
}

/// Whether the time since the last build can't have changed the output.
pub(super) fn is_of_now(dag: &Dag, state: &State, now: i64, model: &Model) -> bool {
    match clock(dag, model) {
        None => true,
        Some(Clock::Day) => state.built_on(&model.name) == Some(date(now).as_str()),
        Some(Clock::Moment) => false,
    }
}
