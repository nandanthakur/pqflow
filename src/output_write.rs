//! Writing a model's output: rows are staged first, then added to the output or put in
//! place of all of it or of single partitions.
//!
//! Local files are moved into place, and the files of a directory in remote storage are
//! uploaded and listed in the run state (`remote_output`). Callers don't see which.

use crate::dag::Model;
use crate::location::Location;
use crate::output_paths::staging_output;
use crate::outputs::Output;
use crate::parquet_write::{write_empty, write_staged, Plans};
use crate::partition_case::check_appended;
use crate::remote_output::{is_stop, Commits, Stop, Write};
use crate::snapshot;
use anyhow::{Context, Result};
use datafusion::prelude::*;

/// One model's write, from before anything changes.
pub(crate) struct OutputWrite<'a> {
    ctx: &'a SessionContext,
    /// The output before the write.
    pub(crate) output: Output<'a>,
    root: &'a Location,
    staging: Location,
    run_id: &'a str,
    commits: Option<&'a Commits>,
    /// Set for a directory in remote storage.
    remote: Option<Write<'a>>,
}

impl<'a> OutputWrite<'a> {
    /// Clear what an interrupted run left behind. `commits` may be `None` for
    /// a local `root`; `stop` is a test's crash (`RunOptions::stop`).
    pub(crate) async fn begin(
        ctx: &'a SessionContext,
        model: &'a Model,
        out: &'a Location,
        root: &'a Location,
        run_id: &'a str,
        commits: Option<&'a Commits>,
        stop: Option<Stop>,
    ) -> Result<Self> {
        let staging = staging_output(root, &model.name);
        staging.remove(ctx).await?;
        let remote = match commits {
            Some(commits) if out.scheme().is_some() && model.writes_directory() => {
                let staging = staging.clone();
                Some(Write::begin(ctx, model, out, staging, run_id, commits, stop).await?)
            }
            _ => None,
        };
        let listed = remote.as_ref().map(|write| write.list().to_vec());
        Ok(Self {
            ctx,
            output: Output::new(model, out.clone(), listed),
            root,
            staging,
            run_id,
            commits,
            remote,
        })
    }

    /// The output as it is now.
    pub(crate) async fn current(&self) -> Output<'a> {
        let Output {
            model, location, ..
        } = &self.output;
        match self.commits {
            Some(commits) => Output::recorded(model, location, commits).await,
            None => Output::new(model, location.clone(), None),
        }
    }

    /// Stage `df` and return its rows. A directory output stages nothing when
    /// there are none.
    pub(crate) async fn stage(&self, df: DataFrame, plans: &Plans, label: &str) -> Result<u64> {
        write_staged(df, self.output.model, &self.staging, plans, label).await
    }

    /// `stage` for a whole output, which is an empty table when `df` has no rows.
    pub(crate) async fn stage_whole(&self, df: DataFrame, plans: &Plans) -> Result<u64> {
        let model = self.output.model;
        let rows = self.stage(df.clone(), plans, "write").await?;
        if rows == 0 && model.writes_directory() {
            write_empty(df, model, &self.staging).await?;
        }
        Ok(rows)
    }

    /// `stage` for rows that `append` adds to the output.
    pub(crate) async fn stage_append(&self, df: DataFrame, plans: &Plans) -> Result<u64> {
        let rows = self.stage(df, plans, "write").await?;
        check_appended(self.ctx, &self.output, &self.staging).await?;
        Ok(rows)
    }

    pub(crate) async fn has_staged(&self) -> Result<bool> {
        self.staging.exists(self.ctx).await
    }

    /// Remove what was staged after the failure `e`, and give `e` back. A stop
    /// is a test's crash: nothing is cleaned up after it.
    pub(crate) async fn discard(&self, e: anyhow::Error) -> anyhow::Error {
        if is_stop(&e) {
            return e;
        }
        match self.staging.remove(self.ctx).await {
            Ok(()) => e,
            Err(c) => e.context(format!("and could not remove {}: {c:#}", self.staging)),
        }
    }

    /// Add the staged files to the output.
    pub(crate) async fn append(&self) -> Result<()> {
        match &self.remote {
            Some(write) => write.commit(|_| false).await,
            None => {
                self.staging
                    .move_into(self.ctx, &self.output.location)
                    .await
            }
        }
    }

    /// Put the staged output in place of the whole output, of which a local
    /// one stays as one of `keep` snapshots.
    pub(crate) async fn replace(&self, keep: u32) -> Result<()> {
        let model = self.output.model;
        match &self.remote {
            Some(write) => write.replace(self.root).await,
            None => {
                snapshot::replace(
                    self.ctx,
                    self.root,
                    &model.name,
                    model.writes_directory(),
                    &self.staging,
                    (self.run_id, keep),
                )
                .await
            }
        }
    }

    /// Remove what a failed write staged for the partition directory `dir`.
    pub(crate) async fn unstage_partition(&self, dir: &str) -> Result<()> {
        self.staging.join(dir).remove(self.ctx).await
    }

    /// Put the staged files in place of the partition directories `dirs`, one
    /// after the other. The new files are moved in before the old ones are
    /// deleted. In remote storage nothing changes until `commit_partitions`.
    pub(crate) async fn replace_partitions(&self, dirs: &[String]) -> Result<()> {
        if self.remote.is_some() {
            return Ok(());
        }
        let (ctx, out) = (self.ctx, &self.output.location);
        for dir in dirs {
            let replaced = async {
                let to = out.join(dir);
                let old_files = to.files(ctx).await?;
                self.staging.join(dir).move_into(ctx, &to).await?;
                for file in &old_files {
                    file.remove(ctx).await?;
                }
                anyhow::Ok(())
            };
            replaced
                .await
                .with_context(|| format!("replacing partition {dir}"))?;
        }
        // Clears the staging directory, which is empty now.
        self.staging.move_into(ctx, out).await
    }

    /// Remove the partition directory `dir`, in remote storage at `commit_partitions`.
    pub(crate) async fn remove_partition(&self, dir: &str) -> Result<()> {
        if self.remote.is_some() {
            return Ok(());
        }
        self.output.location.join(dir).remove(self.ctx).await
    }

    /// In remote storage, replace or remove every partition directory in
    /// `changed` at once. Local ones already are.
    pub(crate) async fn commit_partitions(&self, changed: &[String]) -> Result<()> {
        let Some(write) = &self.remote else {
            return Ok(());
        };
        let replaced = |path: &str| {
            changed
                .iter()
                .any(|dir| path.starts_with(&format!("{dir}/")))
        };
        write.commit(replaced).await
    }
}
