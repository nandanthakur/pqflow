//! The lineage of every model of a project, from plans alone: no output is read.

use crate::describe::lineage::{self, Boundaries, Lineage};
use crate::inputs::sources::{register_connector, register_file};
use crate::inputs::work::Work;
use crate::project::config::{FileSource, Source};
use crate::project::far_times;
use crate::project::history::with_versions;
use crate::project::session::project_session;
use crate::project::vars;
use crate::storage::location::{register_object_stores, Location};
use crate::util::requests::in_order;
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::*;
use futures::StreamExt;
use std::collections::BTreeMap;
use std::path::Path;

/// Register a source for planning only. A file source with no files is not
/// registered.
async fn register_for_plans(
    ctx: &SessionContext,
    work: &Work<'_>,
    name: &str,
    source: &Source,
) -> Result<()> {
    match source {
        Source::File(file) => {
            let loc = file_location(work.root(), name, file)?;
            if loc.exists(ctx).await? {
                let single_file = loc.is_file(ctx).await?;
                register_file(ctx, name, file, &loc.url(), single_file).await?;
            }
        }
        Source::Connector(connector) => {
            register_connector(ctx, work, name, connector).await?;
        }
    }
    Ok(())
}

/// Each model's lineage by column name, or why its SQL doesn't plan. Planned in
/// its own context that never registers an output, so built and unbuilt models agree.
pub(super) type ModelLineage = Result<BTreeMap<String, Lineage>, String>;

pub(super) async fn plan_lineage(
    work: &Work<'_>,
    locations: &[Location],
) -> Result<BTreeMap<String, ModelLineage>> {
    let ctx = project_session(work.config(), None)?;
    register_object_stores(&ctx, locations.iter())?;
    let ctx = &ctx;
    let sources = work
        .config()
        .sources
        .iter()
        .map(|(name, source)| async move {
            register_for_plans(ctx, work, name, source).await.ok()?;
            Some((name.clone(), table_columns(ctx, name).await.ok()?))
        });
    let sources: Vec<_> = in_order(sources.collect()).collect().await;
    let mut known: Boundaries = sources.into_iter().flatten().collect();
    let mut out = BTreeMap::new();
    for model in work.dag().models() {
        let planned = async {
            let df = with_versions(
                model,
                vars::bind(far_times::plan(ctx, &model.sql).await?, model)?,
            )?;
            let plan = df.logical_plan().clone();
            ctx.register_table(model.name.as_str(), df.into_view())?;
            Ok::<_, anyhow::Error>(plan)
        }
        .await;
        out.insert(
            model.name.clone(),
            match planned {
                Ok(plan) => match table_columns(ctx, &model.name).await {
                    Ok(cols) => {
                        known.insert(model.name.clone(), cols);
                        Ok(lineage::trace(&plan, &known).into_iter().collect())
                    }
                    Err(e) => Err(reason(&e)),
                },
                Err(e) => Err(reason(&e)),
            },
        );
    }
    Ok(out)
}

async fn table_columns(ctx: &SessionContext, name: &str) -> Result<Vec<(String, DataType)>> {
    let schema = ctx.table_provider(name).await?.schema();
    Ok(schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect())
}

pub(super) fn file_location(project: &Path, name: &str, file: &FileSource) -> Result<Location> {
    Location::parse(project, &file.path).with_context(|| format!("source '{name}'"))
}

/// The error chain on one line.
pub(super) fn reason(e: &anyhow::Error) -> String {
    format!("{e:#}").replace('\n', " ")
}
