//! Publishing what a stage built or skipped, when its table is behind.

use crate::dag::Model;
use crate::location::Location;
use crate::outputs::{has_rows, max_value};
use crate::publish;
use crate::results::{ModelResult, ModelStatus};
use crate::settings::Materialization;
use crate::state::{self, State};
use anyhow::Result;
use datafusion::common::ScalarValue;
use datafusion::prelude::*;

/// A model whose table may be behind.
pub(super) struct ToPublish<'a> {
    pub(super) model: &'a Model,
    /// `None` for a view.
    pub(super) out: Option<Location>,
    /// The watermark the changed rows start at, when only those are needed.
    pub(super) since: Option<ScalarValue>,
}

/// The watermark of an output a merge is about to update, when that output is
/// what the model's table holds: the table then only needs the rows from it on.
pub(super) async fn published_watermark(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    state: &State,
) -> Result<Option<ScalarValue>> {
    let (Some(publish), Materialization::Incremental { updated_at }) =
        (&model.publish, &model.materialization)
    else {
        return Ok(None);
    };
    let listed = state.output_list(&model.name);
    if model.unique_key.is_empty() || !has_rows(ctx, out, listed).await? {
        return Ok(None);
    }
    let current = state::output_id(ctx, out).await;
    if !current.is_some_and(|id| state.is_published(&model.name, &publish.record(model, id))) {
        return Ok(None);
    }
    max_value(ctx, model, out, updated_at, listed)
        .await
        .map(Some)
}

/// Publish the stage's models whose table does not hold their current output.
/// A failure is returned as text and stops nothing: the output is good and
/// other models may read it.
pub(super) async fn publish_stage(
    ctx: &SessionContext,
    models: Vec<ToPublish<'_>>,
    state: &mut State,
    records: &mut [ModelResult],
    name_width: usize,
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
        if record.as_ref().is_some_and(|r| state.is_published(name, r)) {
            continue;
        }
        match publish::publish(ctx, model, publish, since.as_ref(), name_width).await {
            Ok(line) => {
                println!("{line}");
                if let Some(record) = record {
                    state.record_published(name, record);
                }
            }
            Err(e) => {
                let error = format!("{e:#}");
                if let Some(r) = records.iter_mut().find(|r| r.name == *name) {
                    // Rows and size stay: the model was built.
                    r.status = ModelStatus::Failed;
                    r.error = Some(error.clone());
                }
                failures.push(error);
            }
        }
    }
    failures
}
