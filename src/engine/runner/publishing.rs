//! Publishing what a run built or skipped, when its table is behind.

use crate::engine::publish::{self, Member, Since};
use crate::engine::runner::late;
use crate::engine::runner::run_loop::Run;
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
use anyhow::{anyhow, Result};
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

impl<'a> Run<'a> {
    /// Have those of `models` wait that are published.
    pub(super) fn wait_to_publish(&mut self, models: Vec<ToPublish<'a>>) {
        let published = models.into_iter().filter(|p| p.model.publish.is_some());
        self.waiting.extend(published);
    }

    /// Report that `model` isn't published, and `why`.
    pub(super) fn not_published(&mut self, model: &Model, why: &str) {
        self.options.events.send(Event::NotPublished {
            model: model.name.clone(),
            why: why.to_string(),
        });
        let warning = format!("not published: {why}");
        if let Some(r) = self.records.iter_mut().find(|r| r.name == model.name) {
            r.warning = Some(match r.warning.take() {
                Some(earlier) => format!("{earlier}; {warning}"),
                None => warning,
            });
        }
    }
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

/// Publish models: one, or several in one transaction.
pub(super) async fn publish_models<'a>(
    at: (&Path, &Location),
    ctx: SessionContext,
    commits: Commits,
    mut models: Vec<ToPublish<'a>>,
) -> Vec<Published<'a>> {
    match (models.pop(), models.is_empty()) {
        (None, _) => Vec::new(),
        (Some(model), true) => vec![publish_model(at, ctx, commits, model).await],
        (Some(last), false) => {
            models.push(last);
            publish_group(at.0, ctx, commits, models).await
        }
    }
}

/// Publish those of `models` whose table doesn't hold their current output in one transaction.
async fn publish_group<'a>(
    project: &Path,
    ctx: SessionContext,
    commits: Commits,
    models: Vec<ToPublish<'a>>,
) -> Vec<Published<'a>> {
    let (mut members, mut records) = (Vec::new(), Vec::new());
    for ToPublish { model, out, since } in models {
        let Some(publish) = &model.publish else {
            continue;
        };
        let record = record(&ctx, model, publish, out.as_ref()).await;
        let is_current = |r| commits.state().is_published(&model.name, r);
        if record.as_ref().is_some_and(is_current) {
            continue;
        }
        members.push(Member {
            model,
            publish,
            version: record.as_ref().map(|r| r.output.clone()),
            since,
        });
        records.push((model, record));
    }
    let published = publish::publish_together(project, &ctx, members).await;
    match published.of_kind(ErrorKind::Publish) {
        Ok(events) => records
            .into_iter()
            .zip(events)
            .map(|((model, record), event)| Published {
                model,
                outcome: Ok(Some(event)),
                record,
            })
            .collect(),
        Err(e) => {
            let (kind, error) = (kind_of(&e).unwrap_or(ErrorKind::Publish), format!("{e:#}"));
            records
                .into_iter()
                .map(|(model, _)| Published {
                    model,
                    outcome: Err(kind.error(anyhow!(error.clone()))),
                    record: None,
                })
                .collect()
        }
    }
}

/// What the state would keep of publishing the output `out`; nothing for a view, which has no
/// output to compare, so it is published every time.
async fn record(
    ctx: &SessionContext,
    model: &Model,
    publish: &Publish,
    out: Option<&Location>,
) -> Option<PublishRecord> {
    let id = state::output_id(ctx, out?).await?;
    Some(publish.record(model, id))
}

/// Publish a model, unless its table holds its current output.
async fn publish_model<'a>(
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
    let record = record(&ctx, model, publish, out.as_ref()).await;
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
