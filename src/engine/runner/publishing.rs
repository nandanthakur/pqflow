//! Publishing what a run built or skipped, when its table is behind.

use crate::engine::publish::{self, Since};
use crate::engine::runner::late;
use crate::events::event::{Event, Events};
use crate::events::outcomes::{ModelResult, ModelStatus};
use crate::outputs::output::Output;
use crate::outputs::remote_output::Commits;
use crate::outputs::state::{self, Published as PublishRecord};
use crate::project::config::Publish;
use crate::project::dag::Model;
use crate::project::settings::Materialization;
use crate::storage::location::Location;
use crate::util::errors::{kind_of, ErrorKind, ResultExt};
use anyhow::Result;
use datafusion::common::ScalarValue;
use datafusion::prelude::*;
use std::path::Path;

/// A model whose table may be behind.
pub(super) struct ToPublish<'a> {
    pub(super) model: &'a Model,
    /// `None` for a view.
    pub(super) out: Option<Location>,
    /// Set when only what changed is needed.
    pub(super) since: Option<Since>,
}

/// Whether the model's table holds its current output, as far as the state knows.
pub(super) async fn is_published(
    ctx: &SessionContext,
    output: &Output<'_>,
    commits: &Commits,
) -> bool {
    let model = output.model;
    let Some(publish) = &model.publish else {
        return false;
    };
    let Some(id) = state::output_id(ctx, &output.location).await else {
        return false;
    };
    let now = publish.record(model, id);
    commits.state().is_published(&model.name, &now)
}

/// Where a merge or an append starts to read, when the output that it is about to update is what
/// the model's table holds: the table then only needs the rows from there on.
pub(super) async fn published_watermark(
    ctx: &SessionContext,
    output: &Output<'_>,
    commits: &Commits,
) -> Result<Option<ScalarValue>> {
    let model = output.model;
    let (Some(_), Materialization::Incremental { updated_at }) =
        (&model.publish, &model.materialization)
    else {
        return Ok(None);
    };
    // These rewrite partitions, which may change any row.
    if model.lookback_days.is_some()
        || model.refresh.is_some()
        || !output.has_rows(ctx).await?
        || !is_published(ctx, output, commits).await
    {
        return Ok(None);
    }
    let watermark = output.max_value(ctx, updated_at).await?;
    // The build says what is wrong with it.
    Ok(late::start(model, watermark).ok())
}

/// Whether a run of `model` removes rows from its output, which its destination has to be told.
/// A history only ends them.
fn removes_rows(model: &Model) -> bool {
    model.deletes.any() && !model.keep_history
}

/// Whether a merge has to find the keys of the rows that it removes. For a destination that may
/// have others too, the publish finds all of them.
pub(super) fn needs_deleted(model: &Model) -> bool {
    let is_apart = |publish: &Publish| publish.destination.deletes_apart().is_some();
    removes_rows(model) && !model.publish.as_ref().is_some_and(is_apart)
}

/// Whether the model's destination has to be given every row whatever changed.
pub(super) fn needs_all_rows(model: &Model) -> bool {
    let deletes = |publish: &Publish| publish.destination.deletes();
    removes_rows(model) && !model.publish.as_ref().is_some_and(deletes)
}

/// Whether the model's destination has to be given every row after `erase_when` erased a key:
/// `Since` doesn't say which versions went away. One that remembers its keys finds them itself.
pub(super) fn needs_all_after_erasing(model: &Model) -> bool {
    let is_apart = |publish: &Publish| publish.destination.deletes_apart().is_some();
    !model.publish.as_ref().is_some_and(is_apart)
}

/// What came of a publish.
pub(super) struct Published<'a> {
    pub(super) model: &'a Model,
    /// The event to report, or `None` if the table held the current output already.
    pub(super) outcome: Result<Option<Event>>,
    /// What the state keeps of it; nothing for a view.
    pub(super) record: Option<PublishRecord>,
}

/// Publish a model, unless its table holds its current output.
pub(super) async fn publish_model<'a>(
    (project, root): (&Path, &Location),
    ctx: SessionContext,
    commits: Commits,
    ToPublish { model, out, since }: ToPublish<'a>,
) -> Published<'a> {
    let nothing = Published {
        model,
        outcome: Ok(None),
        record: None,
    };
    let Some(publish) = &model.publish else {
        return nothing;
    };
    // A view has no output to compare, so it is published every time.
    let record = match &out {
        Some(out) => state::output_id(&ctx, out)
            .await
            .map(|id| publish.record(model, id)),
        None => None,
    };
    let is_current = |r| commits.state().is_published(&model.name, r);
    if record.as_ref().is_some_and(is_current) {
        return nothing;
    }
    let version = record.as_ref().map(|r| r.output.as_str());
    let published = publish::publish((project, root), &ctx, model, publish, version, since);
    Published {
        model,
        outcome: published.await.of_kind(ErrorKind::Publish).map(Some),
        record,
    }
}

/// Report and record that a publish failed, and return the error as text. It stops
/// nothing: the output is good and other models may read it.
pub(super) fn publish_failed(
    model: &Model,
    e: &anyhow::Error,
    records: &mut [ModelResult],
    events: &Events,
) -> String {
    let error = format!("{e:#}");
    let kind = kind_of(e).unwrap_or(ErrorKind::Publish);
    events.send(Event::ModelFailed {
        model: model.name.clone(),
        error: error.clone(),
        kind,
    });
    if let Some(r) = records.iter_mut().find(|r| r.name == model.name) {
        // Rows and size stay: the model was built.
        r.status = ModelStatus::Failed;
        r.error = Some(error.clone());
        r.error_kind = Some(kind);
    }
    error
}
