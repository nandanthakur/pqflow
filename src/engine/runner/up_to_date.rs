//! Opening only the sources of the models that `due` says a run may build: opening a folder of
//! CSV or JSON files reads the start of each.
//!
//! It is done for the whole run because a source that can't be opened has to stop it before
//! anything is built.

use crate::engine::runner::failures::Failures;
use crate::engine::runner::RunOptions;
use crate::inputs::sources::{self, reads_of, source_locations};
use crate::inputs::work::Work;
use crate::outputs::state::State;
use crate::project::dag::{clock, reads, Dag, Model};
use crate::project::settings::Materialization;
use crate::storage::location::register_object_stores;
use crate::util::clock::Clock;
use crate::util::time::date;
use anyhow::Result;
use datafusion::prelude::SessionContext;
use std::collections::BTreeSet;

/// Open the sources that the selected models read, but for those that are `up_to_date`. Returns
/// with `--keep-going` the sources that can't be opened.
///
/// A selected view is planned by every run, so its sources are always opened. One that isn't
/// selected may not plan without its sources; it is then one of the run's `broken_views`.
pub(super) async fn open_sources<'a>(
    ctx: &SessionContext,
    work: &'a Work<'a>,
    options: &RunOptions<'_>,
    up_to_date: &BTreeSet<&str>,
) -> Result<Failures<'a>> {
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
    Ok(failures)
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
