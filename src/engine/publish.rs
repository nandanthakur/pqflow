//! `[models.<name>] publish`: after a run builds a model, its output is copied
//! into a table elsewhere. The Parquet output stays the real one, so a failed
//! publish loses nothing and is retried from it.
//!
//! The model's `Destination` does the writing. The run state records which output went to
//! which table, so a rollback, a crash or a new target shows as not published. The
//! update by key is used only when the table holds the output a merge started from.

use crate::events::event::Event;
use crate::outputs::state::Published;
use crate::project::config::{Config, Publish};
use crate::project::connector::Rows;
use crate::project::dag::{Dag, Model};
use crate::project::settings::Materialization;
use crate::project::vars;
use crate::util::sql::newer_than;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::{cast, ident, DataFrame, Expr, SessionContext};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::time::Instant;

impl Publish {
    /// Differs when the table, the server or the key differs, and holds no
    /// part of the login.
    fn target_id(&self, unique_key: &[String]) -> String {
        let mut hasher = DefaultHasher::new();
        format!("{} {unique_key:?}", self.destination.target()).hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }

    /// The record of publishing the output `output`.
    pub(crate) fn record(&self, model: &Model, output: String) -> Published {
        Published {
            table: self.destination.table().to_string(),
            target: self.target_id(&model.unique_key),
            output,
        }
    }
}

/// Two models must not replace each other's rows, and no model may write to
/// a table the project reads.
pub(crate) fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    let mut models: Vec<(&Model, &Publish)> = dag
        .models()
        .iter()
        .filter_map(|m| Some((m, m.publish.as_ref()?)))
        .collect();
    models.sort_by_key(|(m, _)| &m.name);
    for (i, (model, publish)) in models.iter().enumerate() {
        let target = publish.destination.target();
        if let Some((other, _)) = models[..i]
            .iter()
            .find(|(_, p)| p.destination.target() == target)
        {
            bail!(
                "models '{}' and '{}' both publish to the table {}",
                other.name,
                model.name,
                publish.destination.table()
            );
        }
        for (name, source) in cfg.sources.connectors() {
            if source.target().as_ref() == Some(&target) {
                bail!(
                    "model '{}' publishes to the table {}, which is source '{name}'",
                    model.name,
                    publish.destination.table()
                );
            }
        }
    }
    Ok(())
}

/// Fails before anything is built when a model can't be published.
pub(crate) fn check<'a>(models: impl Iterator<Item = &'a Model>) -> Result<()> {
    for model in models {
        let Some(Publish { destination, .. }) = &model.publish else {
            continue;
        };
        destination.check().with_context(|| {
            let table = destination.table();
            format!("model '{}' can't be published to {table}", model.name)
        })?;
    }
    Ok(())
}

/// Copies the model's output, as registered in `ctx`, into its table and
/// returns the line to print. With `since`, the watermark of the output the
/// table holds, only the rows a merge added or replaced are written.
pub(crate) async fn publish(
    ctx: &SessionContext,
    model: &Model,
    publish: &Publish,
    since: Option<&ScalarValue>,
) -> Result<Event> {
    let started = Instant::now();
    let table = publish.destination.table();
    let failed = || format!("publishing model '{}' to the table {table}", model.name);
    let all = output_rows(ctx, model).await.with_context(failed)?;
    let changed = match (&model.materialization, since) {
        (Materialization::Incremental { updated_at }, Some(since)) => Some(
            all.clone()
                .filter(newer_than(updated_at, since.clone(), true))
                .with_context(failed)?,
        ),
        _ => None,
    };
    let rows = Rows::new(&model.name, &model.unique_key, all, changed);
    let written = publish.destination.write(rows).await.with_context(failed)?;
    Ok(Event::Published {
        model: model.name.clone(),
        table: table.to_string(),
        rows: written.rows,
        replaced: written.replaced,
        elapsed: started.elapsed(),
    })
}

/// The output's rows in the types the model's SELECT gives them: partition
/// columns read back as text when an older version wrote them.
async fn output_rows(ctx: &SessionContext, model: &Model) -> Result<DataFrame> {
    let name = model.name.as_str();
    let built = ctx.table_exist(name)?;
    if built && model.partition_by.is_empty() {
        return Ok(ctx.table(name).await?);
    }
    let planned = vars::bind(ctx.sql(&model.sql).await?, model)?;
    // An output with no files left is not registered; it publishes no rows.
    if !built {
        return Ok(planned.limit(0, Some(0))?);
    }
    let types: BTreeMap<&str, _> = planned
        .schema()
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type()))
        .collect();
    let rows = ctx.table(name).await?;
    let columns: Vec<Expr> = rows
        .schema()
        .fields()
        .iter()
        .map(|f| {
            let column = f.name();
            match types.get(column.as_str()) {
                Some(data_type) if model.partition_by.contains(column) => {
                    cast(ident(column), (*data_type).clone()).alias(column)
                }
                _ => ident(column),
            }
        })
        .collect();
    Ok(rows.select(columns)?)
}
