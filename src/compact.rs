//! `pqflow compact`: rewrite a directory output into fewer files.

use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::location::Location;
use crate::runner::{
    base_context, count_rows, model_output, output_root, output_url, read_options, staging_output,
    swap_in, write_staged,
};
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
            } => format!("✓ {name}  {files_before} -> {files_after} files  {rows} rows"),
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
    let ctx = base_context(project, cfg)?;
    let root = output_root(project, cfg)?;
    let mut outcomes = Vec::new();
    for model in dag
        .models()
        .iter()
        .filter(|m| only.is_none_or(|n| m.name == n))
    {
        let out = model_output(project, cfg, model)?;
        let outcome = compact_model(&ctx, &root, model, &out, only.is_some()).await?;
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
) -> Result<Outcome> {
    let name = model.name.clone();
    let skipped = |reason: &str| Outcome::Skipped {
        name: name.clone(),
        reason: reason.to_string(),
    };
    if !model.writes_directory() {
        return Ok(skipped("single-file table"));
    }
    if !out.exists(ctx).await? {
        if named {
            bail!("model '{name}' has not been built; run `pqflow run` first");
        }
        return Ok(skipped("not built"));
    }
    let files_before = out.files(ctx).await?.len();
    if files_before == 0 {
        return Ok(skipped("no files"));
    }

    let staging = staging_output(root, &name);
    // Left behind by a run or compaction that was interrupted.
    staging.remove(ctx).await?;
    if let Err(e) = rewrite(ctx, model, out, &staging).await {
        let e = e.context(format!("compacting model '{name}'"));
        return Err(match staging.remove(ctx).await {
            Ok(()) => e,
            Err(c) => e.context(format!("and could not remove {staging}: {c:#}")),
        });
    }
    swap_in(ctx, root, model, &staging, out)
        .await
        .with_context(|| format!("replacing the output of model '{name}'"))?;
    Ok(Outcome::Compacted {
        files_before,
        files_after: out.files(ctx).await?.len(),
        rows: count_rows(ctx, model, out).await?,
        name,
    })
}

/// Read the output and write it to `staging`.
async fn rewrite(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    staging: &Location,
) -> Result<()> {
    // A plain unpartitioned write spreads over up to four files at once. The
    // option is changed on a copy of the state, because models of a run share
    // the original context.
    let session = if model.target_rows_per_file.is_none() && model.partition_by.is_empty() {
        let mut state = ctx.state();
        state
            .config_mut()
            .options_mut()
            .set("datafusion.execution.minimum_parallel_output_files", "1")?;
        SessionContext::new_with_state(state)
    } else {
        ctx.clone()
    };
    let df = session
        .read_parquet(output_url(model, out), read_options(model))
        .await?;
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
    write_staged(df, model, staging).await?;
    Ok(())
}
