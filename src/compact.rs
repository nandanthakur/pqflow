//! `pqflow compact`: rewrite a directory output into fewer files.
//!
//! The new files are staged and swapped in like a run's, so a failure keeps the old
//! ones: one file per partition, or as many as `target_rows_per_file` asks for, each
//! sorted by `sort_by`.

use crate::config::Config;
use crate::dag::{Dag, Model};
use crate::location::Location;
use crate::lock;
use crate::output_paths::{model_output, output_root, staging_output};
use crate::outputs::{count_rows, read_model, swap_in};
use crate::parquet_write::{one_writer, write_staged, Plans};
use crate::remote_output::{Commits, Write};
use crate::report::thousands;
use crate::snapshot::new_run_id;
use crate::sources::base_context;
use crate::state::StateFile;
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
    if !out.exists(ctx).await? {
        if named {
            bail!("model '{name}' has not been built; run `pqflow run` first");
        }
        return Ok(skipped("not built"));
    }
    let staging = staging_output(root, &name);
    let run_id = new_run_id();
    // Left behind by a run or compaction that was interrupted.
    staging.remove(ctx).await?;
    let write = match commits {
        Some(commits) => {
            Some(Write::begin(ctx, model, out, &staging, &run_id, commits, None).await?)
        }
        None => None,
    };
    let listed = write.as_ref().map(Write::list);
    let files_before = match listed {
        Some(list) => list.len(),
        None => out.files(ctx).await?.len(),
    };
    if files_before == 0 {
        return Ok(skipped("no files"));
    }

    if let Err(e) = rewrite(ctx, model, out, &staging, listed).await {
        let e = e.context(format!("compacting model '{name}'"));
        return Err(match staging.remove(ctx).await {
            Ok(()) => e,
            Err(c) => e.context(format!("and could not remove {staging}: {c:#}")),
        });
    }
    // Nothing is staged when there are no rows; the old files stay as they are.
    if !staging.exists(ctx).await? {
        return Ok(skipped("no rows"));
    }
    match &write {
        Some(write) => write.replace(root).await,
        None => swap_in(ctx, root, model, &staging, out).await,
    }
    .with_context(|| format!("replacing the output of model '{name}'"))?;
    let listed = match commits {
        Some(commits) => commits.list(&name).await,
        None => None,
    };
    Ok(Outcome::Compacted {
        files_before,
        files_after: match &listed {
            Some(list) => list.len(),
            None => out.files(ctx).await?.len(),
        },
        rows: count_rows(ctx, model, out, listed.as_deref()).await?,
        name,
    })
}

/// Read the output and write it to `staging`.
async fn rewrite(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    staging: &Location,
    listed: Option<&[String]>,
) -> Result<()> {
    let mut df = read_model(ctx, model, out, listed).await?;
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
    write_staged(df, model, staging, &Plans::default(), "write").await?;
    Ok(())
}
