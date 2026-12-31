//! Writing a model's output: rows are staged first, then added to the output or put in
//! place of all of it or of single partitions.
//!
//! Local files are moved into place (`local_output`), and the files of a directory in
//! remote storage are uploaded and listed in the run state (`remote_output`). Callers
//! don't see which.

use crate::outputs::executed_plans::Plans;
use crate::outputs::local_output;
use crate::outputs::output::{swap_layout, Output};
use crate::outputs::parquet_write::{write_empty, write_staged};
use crate::outputs::partition_case::check_appended;
use crate::outputs::remote_output::{is_stop, Commits, Stop, Write};
use crate::outputs::snapshot;
use crate::project::dag::Model;
use crate::project::output_paths::staging_output;
use crate::storage::location::Location;
use anyhow::{Context, Result};
use datafusion::prelude::*;

/// One model's write, from before anything changes.
pub(crate) struct OutputWrite<'a> {
    ctx: &'a SessionContext,
    /// The output before the write.
    pub(crate) output: Output<'a>,
    root: &'a Location,
    staging: Location,
    /// Where in `staging` rows are staged: all of it, until `restage`.
    stage_in: Location,
    run_id: &'a str,
    commits: Option<&'a Commits>,
    /// Set for a directory in remote storage.
    remote: Option<Write<'a>>,
}

impl<'a> OutputWrite<'a> {
    /// Clear or finish what an interrupted run left behind. `commits` may be `None` for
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
        local_output::recover(ctx, root, &model.name).await?;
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
            stage_in: staging.clone(),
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
            Some(commits) => Output::recorded(model, location, commits),
            None => Output::new(model, location.clone(), None),
        }
    }

    /// Stage `df` and return its rows. A directory output stages nothing when
    /// there are none.
    pub(crate) async fn stage(&self, df: DataFrame, plans: &Plans, label: &str) -> Result<u64> {
        write_staged(df, self.output.model, &self.stage_in, plans, label).await
    }

    /// `stage` for a whole output, which is an empty table when `df` has no rows.
    pub(crate) async fn stage_whole(&self, df: DataFrame, plans: &Plans) -> Result<u64> {
        let model = self.output.model;
        let rows = self.stage(df.clone(), plans, "write").await?;
        if rows == 0 && model.writes_directory() {
            write_empty(df, model, &self.stage_in).await?;
        }
        Ok(rows)
    }

    /// `stage` for rows that `append` adds to the output.
    pub(crate) async fn stage_append(&self, df: DataFrame, plans: &Plans) -> Result<u64> {
        let rows = self.stage(df, plans, "write").await?;
        check_appended(self.ctx, &self.output, &self.stage_in).await?;
        Ok(rows)
    }

    /// What is staged, as an output. Only right for a whole one.
    pub(crate) fn staged(&self) -> Output<'a> {
        Output::new(self.output.model, self.stage_in.clone(), None)
    }

    pub(crate) async fn has_staged(&self) -> Result<bool> {
        self.stage_in.exists(self.ctx).await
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
            Some(write) => write.commit(&self.stage_in, |_| false).await,
            None => {
                let name = &self.output.model.name;
                local_output::append(self.ctx, self.root, name, &self.stage_in).await
            }
        }
    }

    /// Put the staged output in place of the whole output, which stays as one of
    /// `keep` snapshots.
    pub(crate) async fn replace(&self, keep: u32) -> Result<()> {
        let model = self.output.model;
        let (ctx, root, snapshot) = (self.ctx, self.root, (self.run_id, keep));
        let listed = self.commits.and_then(|commits| commits.list(&model.name));
        let copied =
            snapshot::copy_old(ctx, root, &model.name, listed.as_deref(), snapshot).await?;
        self.swap(keep).await?;
        if copied {
            snapshot::finish(ctx, root, &model.name, snapshot).await;
        }
        Ok(())
    }

    async fn swap(&self, keep: u32) -> Result<()> {
        let model = self.output.model;
        match &self.remote {
            // One file in object storage. What it replaces is copied already.
            None if self.root.local_path().is_none() => {
                swap_layout(
                    self.ctx,
                    self.root,
                    &model.name,
                    model.writes_directory(),
                    &self.stage_in,
                    None,
                )
                .await
            }
            Some(write) => write.replace(&self.stage_in, self.root).await,
            None => {
                snapshot::replace(
                    self.ctx,
                    self.root,
                    &model.name,
                    model.writes_directory(),
                    &self.stage_in,
                    (self.run_id, keep),
                )
                .await
            }
        }
    }

    /// Leave what is staged behind and stage in a new folder. DataFusion doesn't wait
    /// for the files of a write that failed, so one can still appear in the old folder,
    /// complete, after the folder was cleared: its rows would be there twice.
    ///
    /// Returns whether the partitions replaced so far have to be staged again, as in
    /// remote storage, where they are only staged until `commit_partitions`.
    pub(crate) fn restage(&mut self) -> bool {
        self.stage_in = self.staging.join("retry");
        self.remote.is_some()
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
                self.stage_in.join(dir).move_into(ctx, &to).await?;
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
        self.stage_in.move_into(ctx, out).await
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
            return self.clear_left_behind().await;
        };
        let replaced = |path: &str| {
            changed
                .iter()
                .any(|dir| path.starts_with(&format!("{dir}/")))
        };
        write.commit(&self.stage_in, replaced).await
    }

    /// Remove what `restage` left behind of a local output.
    async fn clear_left_behind(&self) -> Result<()> {
        match self.staging.remove(self.ctx).await {
            // A file of the failed write appeared just now. The output is complete, and
            // the model's next run removes the folder.
            Err(e) if is_not_empty(&e) => Ok(()),
            removed => removed,
        }
    }
}

fn is_not_empty(e: &anyhow::Error) -> bool {
    e.downcast_ref::<std::io::Error>()
        .is_some_and(|e| e.kind() == std::io::ErrorKind::DirectoryNotEmpty)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::StateFile;
    use crate::project::dag::Dag;
    use crate::storage::location::{register_object_stores, use_store, Scheme};
    use object_store::memory::InMemory;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    /// Stage one day twice with a `restage` in between, as if a failed write had
    /// finished its file, and count the rows of the output.
    async fn rows_after_restage(root: Location) -> usize {
        let ctx = SessionContext::new();
        register_object_stores(&ctx, [&root]).unwrap();
        let sql = "-- pqflow: partition_by=day\nSELECT 1 AS id";
        let models = BTreeMap::from([("m".to_string(), sql.to_string())]);
        let dag = Dag::from_sql(models, &BTreeSet::new()).unwrap();
        let dag = dag.with_settings(&BTreeMap::new()).unwrap();
        let (file, state) = StateFile::open(&ctx, &root, true).await.unwrap();
        let commits = Commits::new(file, state);
        let (model, out) = (dag.get("m").unwrap(), root.join("m"));
        let mut write = OutputWrite::begin(&ctx, model, &out, &root, "1", Some(&commits), None)
            .await
            .unwrap();
        let day = "SELECT 1 AS id, DATE '2026-01-01' AS day";
        let dirs = ["day=2026-01-01".to_string()];
        let stage = async |write: &OutputWrite<'_>| {
            let rows = ctx.sql(day).await.unwrap();
            write.stage(rows, &Plans::default(), "write").await.unwrap()
        };
        stage(&write).await;
        assert_eq!(write.restage(), root.scheme().is_some());
        stage(&write).await;
        write.replace_partitions(&dirs).await.unwrap();
        write.commit_partitions(&dirs).await.unwrap();
        assert!(!root.join(".m.staging").exists(&ctx).await.unwrap());
        let output = write.current().await.read(&ctx).await.unwrap();
        output.count().await.unwrap()
    }

    #[tokio::test]
    async fn what_a_failed_write_still_stages_is_left_out_locally() {
        let dir = std::env::temp_dir().join(format!("pqflow-restage-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let rows = rows_after_restage(Location::parse(&dir, "out").unwrap()).await;
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn what_a_failed_write_still_stages_is_left_out_in_remote_storage() {
        use_store(Scheme::S3, "restage", Arc::new(InMemory::new()));
        let root = Location::parse(std::path::Path::new("."), "s3://restage/out").unwrap();
        assert_eq!(rows_after_restage(root).await, 1);
    }
}
