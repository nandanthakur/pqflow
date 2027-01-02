//! `pqflow query --as-of <run-id>`: reading every model as a run left it, from the
//! snapshots `snapshot` keeps.

use crate::engine::history;
use crate::engine::query::{quarantines_read, tables_of_query};
use crate::inputs::sources::{self, output_context, reads_of};
use crate::inputs::work::Work;
use crate::outputs::output::{register_view, Output};
use crate::outputs::output_types::register_output;
use crate::outputs::snapshot::{check_name, snapshot_dir, stored};
use crate::outputs::state::read_saved;
use crate::project::dag::Model;
use crate::project::output_paths::output_root;
use crate::project::vars;
use crate::storage::location::Location;
use crate::util::errors::{ErrorKind, ResultExt};
use anyhow::{bail, Context, Result};
use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionContext};
use std::collections::BTreeSet;

/// A context with the sources the models read, and every model output as of `run_id`: from
/// that run's snapshot where the model has one, from its current output
/// otherwise. Views are planned on top. Fails when no model has such a snapshot.
pub async fn context_as_of(work: &Work<'_>, run_id: &str) -> Result<SessionContext> {
    context_as_of_for(work, run_id, &reads_of(work.dag().models())).await
}

/// `context_as_of`, opening only the sources that reading `tables` needs.
async fn context_as_of_for(
    work: &Work<'_>,
    run_id: &str,
    tables: &BTreeSet<String>,
) -> Result<SessionContext> {
    check_name("run id", run_id)?;
    let root = output_root(work)?;
    let ctx = output_context(work, None)?;
    let state = read_saved(&ctx, &root).await?;
    sources::open(&ctx, work, tables).await?;
    let mut found = false;
    for model in work.dag().models().iter().filter(|m| m.has_output()) {
        let snapshot = snapshot_dir(&root, &model.name, run_id);
        if let [(entry, stored)] = stored(&ctx, &snapshot, &model.name).await?.as_slice() {
            register_stored(&ctx, model, entry, stored).await?;
            found = true;
            continue;
        }
        let output = Output::saved(work, &state, model)?;
        output.register(&ctx, false).await?;
    }
    if !found {
        bail!("no model has a snapshot for run id '{run_id}'");
    }
    // A view that does not plan stays unregistered, as in `query`.
    for model in work.dag().models().iter().filter(|m| !m.has_output()) {
        let _ = register_view(&ctx, model).await;
    }
    Ok(ctx)
}

/// Register a snapshot's output. One in the model's current layout goes
/// through `Output::register`; one from before a layout change is read as it
/// is, without partition columns.
async fn register_stored(
    ctx: &SessionContext,
    model: &Model,
    entry: &str,
    stored: &Location,
) -> Result<()> {
    if (entry == model.name) == model.writes_directory() {
        let output = Output::new(model, stored.clone(), None);
        return output.register(ctx, false).await;
    }
    let url = if entry == model.name {
        format!("{}/", stored.url())
    } else {
        stored.url()
    };
    register_output(ctx, &model.name, &url, ParquetReadOptions::default())
        .await
        .with_context(|| format!("registering model '{}' from its snapshot", model.name))
}

/// `pqflow query --as-of <run-id>`: the rows of `sql` in `context_as_of`, not
/// computed yet.
pub async fn query_as_of(work: &Work<'_>, run_id: &str, sql: &str) -> Result<DataFrame> {
    if let Some(table) = quarantines_read(sql).first() {
        bail!("a snapshot doesn't have the rows in quarantine: query quarantine.{table} without --as-of");
    }
    let sql = &work
        .config()
        .functions
        .expanded(sql)
        .of_kind(ErrorKind::Sql)?;
    let tables = tables_of_query(work, sql)?;
    let ctx = context_as_of_for(work, run_id, &tables).await?;
    history::register(&ctx, work, sql).await?;
    vars::plan_query(&ctx, sql, work.vars()).await
}
