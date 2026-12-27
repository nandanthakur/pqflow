//! Publishing what a stage built or skipped, when its table is behind.

use crate::engine::publish;
use crate::events::event::{Event, Events};
use crate::events::outcomes::{ModelResult, ModelStatus};
use crate::outputs::output::Output;
use crate::outputs::remote_output::Commits;
use crate::outputs::state;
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
    /// The watermark the changed rows start at, when only those are needed.
    pub(super) since: Option<ScalarValue>,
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

/// The watermark of an output a merge is about to update, when that output is
/// what the model's table holds: the table then only needs the rows from it on.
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
    if model.unique_key.is_empty()
        || !output.has_rows(ctx).await?
        || !is_published(ctx, output, commits).await
    {
        return Ok(None);
    }
    output.max_value(ctx, updated_at).await.map(Some)
}

/// Publish the stage's models whose table does not hold their current output.
/// A failure is returned as text and stops nothing: the output is good and
/// other models may read it.
pub(super) async fn publish_stage(
    project: &Path,
    ctx: &SessionContext,
    models: Vec<ToPublish<'_>>,
    commits: &Commits,
    records: &mut [ModelResult],
    events: &Events,
) -> Vec<String> {
    let mut failures = Vec::new();
    for ToPublish { model, out, since } in models {
        let Some(publish) = &model.publish else {
            continue;
        };
        let name = &model.name;
        // A view has no output to compare, so it is published every time.
        let record = match &out {
            Some(out) => state::output_id(ctx, out)
                .await
                .map(|id| publish.record(model, id)),
            None => None,
        };
        if record
            .as_ref()
            .is_some_and(|r| commits.state().is_published(name, r))
        {
            continue;
        }
        let version = record.as_ref().map(|r| r.output.as_str());
        let published = publish::publish(project, ctx, model, publish, version, since.as_ref());
        match published.await.of_kind(ErrorKind::Publish) {
            Ok(event) => {
                events.send(event);
                if let Some(record) = record {
                    commits.state().record_published(name, record);
                }
            }
            Err(e) => {
                let error = format!("{e:#}");
                let kind = kind_of(&e).unwrap_or(ErrorKind::Publish);
                events.send(Event::ModelFailed {
                    model: name.clone(),
                    error: error.clone(),
                    kind,
                });
                if let Some(r) = records.iter_mut().find(|r| r.name == *name) {
                    // Rows and size stay: the model was built.
                    r.status = ModelStatus::Failed;
                    r.error = Some(error.clone());
                    r.error_kind = Some(kind);
                }
                failures.push(error);
            }
        }
    }
    failures
}
