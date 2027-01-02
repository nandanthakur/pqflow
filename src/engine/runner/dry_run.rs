//! `run --dry-run`: what a run would do. It makes the checks that a run makes before its first
//! model and decides as a run does, but takes no lock, opens no source and writes nothing. So a
//! source that can't be opened, or SQL that doesn't plan, is only found by the run.

use crate::engine::publish::retain;
use crate::engine::runner::renamed::During;
use crate::engine::runner::run_loop::unix_now;
use crate::engine::runner::testing::Gate;
use crate::engine::runner::{
    apart, check_project, check_selected, check_upstream_built, due, renamed, RunOptions,
};
use crate::events::event::Event;
use crate::events::outcomes::{Action, Decision};
use crate::inputs::sources::output_context;
use crate::inputs::work::Work;
use crate::outputs::output::Output;
use crate::outputs::state::{State, StateFile};
use crate::project::dag::{Dag, Model};
use crate::project::output_paths::output_root;

use anyhow::Result;
use datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet};

/// What `run_with` would do with each selected model, in run order.
pub async fn plan(work: &Work<'_>, options: &RunOptions<'_>) -> Result<Vec<Decision>> {
    check_project(work, options)?;
    check_selected(work, options)?;
    if options.test {
        Gate::new(work, options, &mut Vec::new())?;
    }
    let now = options.now.unwrap_or_else(unix_now);
    let ctx = output_context(work, work.config().memory_limit.as_ref())?;
    options.events.attach(&ctx);
    let root = output_root(work)?;
    let (_, mut state) = StateFile::open(&ctx, &root, !options.reset_state).await?;
    apart::check(&ctx, work, &mut state).await?;
    // As the run does, which then saves it.
    retain(&mut state, work.dag());
    check_upstream_built(&ctx, work, &state, options).await?;
    let due = due::decide(&ctx, work, options, &state, now).await;
    let decisions: Vec<Decision> = due.iter().map(|due| due.decision()).collect();
    for decision in &decisions {
        options.events.send(Event::Decided(decision.clone()));
    }
    for due in due.iter().filter(|due| due.action == Action::Build) {
        let output = Output::saved(work, &state, due.model)?;
        let earlier = renamed::earlier_names(&state, &output);
        if let Some(warning) =
            renamed::warning(&ctx, &root, earlier, &output, During::DryRun).await?
        {
            options.events.warn(warning);
        }
    }
    warn_about_others(&ctx, work, options, &state, now).await;
    Ok(decisions)
}

/// Warn about each model outside the selection that a selected one reads, through others too,
/// and that a run of everything would build for a change. A run doesn't look: it would list the
/// files of all of them each time, where only a part of the project is run on purpose.
async fn warn_about_others(
    ctx: &SessionContext,
    work: &Work<'_>,
    options: &RunOptions<'_>,
    state: &State,
    now: i64,
) {
    // With `--full` the state says nothing about them.
    if options.reset_state {
        return;
    }
    let mut others = others_read(work.dag(), options);
    others.retain(|name, _| !work.elsewhere().contains_key(*name));
    let names = others.keys().map(ToString::to_string).collect();
    let as_if_selected = RunOptions {
        selected: Some(&names),
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    for due in due::decide(ctx, work, &as_if_selected, state, now).await {
        let (name, changes) = (due.model.name.as_str(), due.changes());
        if !changes.is_empty() {
            options.events.warn(format!(
                "'{name}', which '{}' reads, is not selected and out of date: {}",
                others[name],
                changes.join("; ")
            ));
        }
    }
}

/// The models outside the selection that selected ones are made from, each with the first of
/// those.
fn others_read<'a>(dag: &'a Dag, options: &RunOptions<'_>) -> BTreeMap<&'a str, &'a str> {
    let mut others = BTreeMap::new();
    for reader in dag.models().iter().filter(|m| options.selects(&m.name)) {
        let mut seen = BTreeSet::new();
        let mut todo: Vec<&Model> = vec![reader];
        while let Some(model) = todo.pop() {
            let read = model.deps.iter().filter(|dep| !options.selects(dep));
            for dep in read.filter_map(|dep| dag.get(dep)) {
                if seen.insert(&dep.name) {
                    others
                        .entry(dep.name.as_str())
                        .or_insert(reader.name.as_str());
                    todo.push(dep);
                }
            }
        }
    }
    others
}
