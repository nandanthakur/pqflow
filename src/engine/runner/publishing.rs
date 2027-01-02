//! Publishing what a run built or skipped, when its table is behind.

use crate::engine::publish::{self, Member, Since};
use crate::engine::runner::add_warning;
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

/// A model, and one of its destinations that may be behind.
pub(super) struct ToPublish<'a> {
    pub(super) model: &'a Model,
    pub(super) publish: &'a Publish,
    /// `None` for a view.
    pub(super) out: Option<Location>,
    /// Set when only what changed is needed.
    pub(super) since: Option<Since>,
}

impl<'a> ToPublish<'a> {
    /// All of a model's output, to every destination of it.
    pub(super) fn all(model: &'a Model, out: Option<&Location>) -> Vec<Self> {
        let all = model.publish.iter().map(|publish| Self {
            model,
            publish,
            out: out.cloned(),
            since: None,
        });
        all.collect()
    }

    /// `why` it isn't published, for a model where that says nothing of its other destinations.
    pub(super) fn held(&self, why: &str) -> String {
        match self.model.publish.len() {
            1 => why.to_string(),
            _ => format!("{}: {why}", self.publish.destination.table()),
        }
    }

    /// This one once its model is built. `since` stays only if the publish would get all that
    /// changed: a destination may keep the rows of the keys in `deleted` otherwise.
    pub(super) fn once_built(
        self,
        is_known: bool,
        is_erased: bool,
        (deleted, added): (Option<DataFrame>, Option<DataFrame>),
    ) -> Self {
        let is_known = is_known && !(is_erased && needs_all_after_erasing(self.publish));
        let since = self.since.filter(|_| is_known);
        Self {
            since: since.map(|since| since.with(deleted, added)),
            ..self
        }
    }
}

impl<'a> Run<'a> {
    pub(super) fn wait_to_publish(&mut self, models: Vec<ToPublish<'a>>) {
        if !self.options.no_publish {
            self.waiting.extend(models);
        }
    }

    /// Report that what still waits isn't published: because of `why`, or of what would go with it.
    pub(super) fn leave_waiting(&mut self, why: &str) {
        let waiting = std::mem::take(&mut self.waiting).into_iter();
        let mut left: Vec<(&Model, String)> = waiting
            .map(|p| (p.model, self.held_with(&p).unwrap_or(why.to_string())))
            .collect();
        left.dedup_by(|a, b| a.0.name == b.0.name && a.1 == b.1);
        for (model, why) in left {
            self.not_published(model, &why);
        }
    }

    /// Report that `model` isn't published, and `why`.
    pub(super) fn not_published(&mut self, model: &Model, why: &str) {
        self.options.events.send(Event::NotPublished {
            model: model.name.clone(),
            why: why.to_string(),
        });
        let warning = format!("not published: {why}");
        add_warning(self.records, &model.name, warning);
    }
}

/// Whether each destination of the model holds its current output, as far as the state knows.
/// A state from before the places were kept learns them.
pub(super) async fn are_published(
    ctx: &SessionContext,
    output: &Output<'_>,
    commits: &Commits,
) -> Vec<bool> {
    let model = output.model;
    if model.publish.is_empty() {
        return Vec::new();
    }
    let Some(id) = state::output_id(ctx, &output.location).await else {
        return vec![false; model.publish.len()];
    };
    let mut state = commits.state();
    let is_published = |publish: &Publish| {
        let now = publish.record(model, id.clone());
        let is_published = state.is_published(&model.name, &now);
        if is_published {
            state.learn_place(&model.name, &now);
        }
        is_published
    };
    model.publish.iter().map(is_published).collect()
}

/// What to publish of a build that is going to update `output`: only what it changes, where a table
/// has all the rest. `now` is the time of the run.
pub(super) async fn changes<'a>(
    ctx: &SessionContext,
    model: &'a Model,
    output: &Output<'_>,
    (commits, now): (&Commits, i64),
) -> Result<Vec<ToPublish<'a>>> {
    let is_published = are_published(ctx, output, commits).await;
    let watermark = published_watermark(ctx, output, &is_published).await?;
    let since = watermark.map(|watermark| Since {
        watermark,
        now,
        deleted: None,
        added: None,
    });
    let all = ToPublish::all(model, Some(&output.location)).into_iter();
    let publish = all.zip(is_published).map(|(publish, is_published)| {
        // With a history of some columns, the others are new in old versions too.
        let is_enough =
            is_published && model.history_of.is_empty() && !needs_all_rows(model, publish.publish);
        let since = since.clone().filter(|_| is_enough);
        ToPublish { since, ..publish }
    });
    Ok(publish.collect())
}

/// Where a merge or an append starts to read, if one of the model's tables holds the output that it
/// is about to update, as `is_published` says: that table then only needs the rows from there on.
async fn published_watermark(
    ctx: &SessionContext,
    output: &Output<'_>,
    is_published: &[bool],
) -> Result<Option<ScalarValue>> {
    let model = output.model;
    let Materialization::Incremental { updated_at } = &model.materialization else {
        return Ok(None);
    };
    // These rewrite partitions, which may change any row.
    if model.lookback_days.is_some()
        || model.refresh.is_some()
        || !is_published.contains(&true)
        || !output.has_rows(ctx).await?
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
pub(super) fn needs_deleted(model: &Model, publish: &Publish) -> bool {
    removes_rows(model) && publish.destination.deletes_apart().is_none()
}

/// Whether a destination has to be given every row whatever changed.
fn needs_all_rows(model: &Model, publish: &Publish) -> bool {
    removes_rows(model) && !publish.destination.deletes()
}

/// Whether a destination has to be given every row after `erase_when` erased a key:
/// `Since` doesn't say which versions went away. One that remembers its keys finds them itself.
fn needs_all_after_erasing(publish: &Publish) -> bool {
    publish.destination.deletes_apart().is_none()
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
    for member in models {
        let ToPublish {
            model,
            publish,
            out,
            since,
        } = member;
        let record = record(&ctx, &commits, model, publish, out.as_ref()).await;
        let is_current = |r| commits.state().is_published(&model.name, r);
        if record.as_ref().is_some_and(is_current) {
            continue;
        }
        members.push(Member {
            model,
            publish,
            record: record.clone(),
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
    commits: &Commits,
    model: &Model,
    publish: &Publish,
    out: Option<&Location>,
) -> Option<PublishRecord> {
    let id = state::output_id(ctx, out?).await?;
    let record = publish.record(model, id);
    let owner = commits.state().owner(&model.name, &record);
    Some(PublishRecord { owner, ..record })
}

/// Publish a model, unless its table holds its current output.
async fn publish_model<'a>(
    (project, root): (&Path, &Location),
    ctx: SessionContext,
    commits: Commits,
    to_publish: ToPublish<'a>,
) -> Published<'a> {
    let ToPublish {
        model,
        publish,
        out,
        since,
    } = to_publish;
    let nothing = Published {
        model,
        outcome: Ok(None),
        record: None,
    };
    let record = record(&ctx, &commits, model, publish, out.as_ref()).await;
    let is_current = |r| commits.state().is_published(&model.name, r);
    if record.as_ref().is_some_and(is_current) {
        return nothing;
    }
    let of = record.as_ref();
    let published = publish::publish((project, root), &ctx, model, publish, of, since);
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
        // Rows and size stay: the model was built. Another of its destinations may have failed too.
        let earlier = r.error.take_if(|_| r.status == ModelStatus::Failed);
        r.status = ModelStatus::Failed;
        r.error = Some(match earlier {
            Some(earlier) => format!("{earlier}\n{error}"),
            None => error.clone(),
        });
        r.error_kind = r.error_kind.or(Some(kind));
    }
    error
}
