//! `pqflow compact`: rewrite a directory output into fewer files.
//!
//! The new files are staged and swapped in like a run's, so a failure keeps the old
//! ones: one file per partition, or as many as `target_rows_per_file` asks for, each
//! sorted by `sort_by`.

use crate::connectors::sources::base_context;
use crate::outputs::executed_plans::Plans;
use crate::outputs::local_output;
use crate::outputs::output_write::OutputWrite;
use crate::outputs::parquet_write::one_writer;
use crate::outputs::remote_output::Commits;
use crate::outputs::snapshot::new_run_id;
use crate::outputs::state::StateFile;
use crate::project::config::Config;
use crate::project::dag::{Dag, Model};
use crate::project::output_paths::{model_output, output_root};
use crate::storage::location::Location;
use crate::storage::lock;
use crate::util::units::thousands;
use anyhow::{bail, Context, Result};
use datafusion::prelude::*;
use std::path::Path;

/// What compacting one model did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Compacted {
        name: String,
        files_before: usize,
        files_after: usize,
        rows: u64,
    },
    /// Nothing was changed, and why.
    Skipped { name: String, reason: String },
}

impl Outcome {
    /// `✓ name  3 -> 1 files  75 rows`, or `- name  nothing to compact (why)`.
    pub fn line(&self) -> String {
        match self {
            Self::Compacted {
                name,
                files_before,
                files_after,
                rows,
            } => format!(
                "✓ {name}  {files_before} -> {files_after} files  {} rows",
                thousands(*rows)
            ),
            Self::Skipped { name, reason } => format!("- {name}  nothing to compact ({reason})"),
        }
    }
}

/// Compact `only` (a model name), or every model, in DAG order, printing a
/// line as each finishes. Upstream and downstream models are not touched.
pub async fn compact(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    only: Option<&str>,
) -> Result<Vec<Outcome>> {
    if let Some(name) = only {
        if dag.get(name).is_none() {
            bail!("unknown model '{name}'");
        }
    }
    let root = output_root(project, cfg)?;
    let _lock = lock::acquire(&root).await?;
    let ctx = base_context(project, cfg)?;
    let commits = match &root {
        Location::Local(_) => None,
        Location::Remote { .. } => {
            let (file, state) = StateFile::open(&ctx, &root, true).await?;
            let commits = Commits::new(file, state.clone());
            // A run that overlaps this one fails here, before anything changes.
            commits.save(&ctx, &state).await?;
            Some(commits)
        }
    };
    let mut outcomes = Vec::new();
    for model in dag
        .models()
        .iter()
        .filter(|m| only.is_none_or(|n| m.name == n))
    {
        let out = model_output(project, cfg, model)?;
        let outcome =
            compact_model(&ctx, &root, model, &out, only.is_some(), commits.as_ref()).await?;
        println!("{}", outcome.line());
        outcomes.push(outcome);
    }
    Ok(outcomes)
}

async fn compact_model(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
    out: &Location,
    named: bool,
    commits: Option<&Commits>,
) -> Result<Outcome> {
    let name = model.name.clone();
    let skipped = |reason: &str| Outcome::Skipped {
        name: name.clone(),
        reason: reason.to_string(),
    };
    if !model.has_output() {
        return Ok(skipped("view"));
    }
    if !model.writes_directory() {
        return Ok(skipped("single-file table"));
    }
    // First, or an output that a killed run moved away would pass for one never built.
    if root.local_path().is_some() {
        local_output::recover(ctx, root, &name).await?;
    }
    if !out.exists(ctx).await? {
        if named {
            bail!("model '{name}' has not been built; run `pqflow run` first");
        }
        return Ok(skipped("not built"));
    }
    let run_id = new_run_id();
    let write = OutputWrite::begin(ctx, model, out, root, &run_id, commits, None).await?;
    let files_before = write.output.files(ctx).await?.len();
    if files_before == 0 {
        return Ok(skipped("no files"));
    }

    if let Err(e) = rewrite(ctx, &write).await {
        let e = e.context(format!("compacting model '{name}'"));
        return Err(write.discard(e).await);
    }
    // Nothing is staged when there are no rows; the old files stay as they are.
    if !write.has_staged().await? {
        return Ok(skipped("no rows"));
    }
    // The rows are the same, so the old files are no snapshot.
    write
        .replace(0)
        .await
        .with_context(|| format!("replacing the output of model '{name}'"))?;
    let output = write.current().await;
    Ok(Outcome::Compacted {
        files_before,
        files_after: output.files(ctx).await?.len(),
        rows: output.count(ctx).await?,
        name,
    })
}

/// Read the output and stage it again.
async fn rewrite(ctx: &SessionContext, write: &OutputWrite<'_>) -> Result<()> {
    let model = write.output.model;
    let mut df = write.output.read(ctx).await?;
    // Without a target, an unpartitioned output must come out as one file;
    // with one, `write_staged` limits each pass itself.
    if model.target_rows_per_file.is_none() && model.partition_by.is_empty() {
        df = one_writer(df)?;
    }
    if let Some(column) = model
        .partition_by
        .iter()
        .find(|c| df.schema().field_with_unqualified_name(c).is_err())
    {
        bail!(
            "the output has no partition column '{column}'; run `pqflow run --full-refresh` \
             to rebuild it"
        );
    }
    write.stage(df, &Plans::default(), "write").await?;
    Ok(())
}
