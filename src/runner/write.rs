//! Writing one model: picks the append, merge, partition or whole rewrite, stages
//! the rows, then puts them in place.
//!
//! Rows always go to the staging path first, so a model that fails keeps its previous
//! output. An append checks its columns against the output before it writes.
//!
//! A SELECT without rows leaves an empty table, not a missing one: a directory output
//! gets one file with the columns and no rows, and the next run starts it again.

use crate::location::Location;
use crate::output_paths::staging_output;
use crate::outputs::{has_data, has_rows, max_value};
use crate::parquet_write::{write_empty, write_staged};
use crate::remote_output::{self, Commits, Stop, Write};
use crate::runner::build::Build;
use crate::runner::merge::merged_rows;
use crate::runner::partitions::{
    check_no_null_days, day_text, existing_days, refresh_partitions, rewrite_window,
};
use crate::settings::Materialization;
use crate::snapshot;
use crate::sql::newer_than;
use crate::vars;
use crate::write_checks::{
    check_append_schema, check_bloom_columns, check_columns, check_parquet_columns, date_setting,
};
use anyhow::{Context, Result};
use datafusion::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

/// What a model run wrote.
pub(super) enum Written {
    Rebuilt(u64),
    Appended(u64),
    /// A lookback run: rows written, partitions changed, partitions in the output.
    Rewrote {
        rows: u64,
        rewrote: u64,
        partitions: u64,
    },
    /// A refresh run: rows written, partitions checked and changed, partitions
    /// in the output, and when each partition was last refreshed.
    Refreshed {
        rows: u64,
        checked: u64,
        rewrote: u64,
        partitions: u64,
        refreshed: BTreeMap<String, i64>,
        /// The output had files before this run.
        had_output: bool,
    },
}

/// Where a model's rows go. `write` is set for a directory output in remote
/// storage, which is read and replaced by its object list.
pub(super) struct Target<'a> {
    pub(super) out: &'a Location,
    pub(super) staging: &'a Location,
    pub(super) write: Option<Write<'a>>,
}

impl Target<'_> {
    /// The output's recorded objects before the write.
    pub(super) fn listed(&self) -> Option<&[String]> {
        self.write.as_ref().map(Write::list)
    }
}

/// How a model's output is replaced this run: the snapshots it keeps and, for
/// a directory in remote storage, the run state that records its objects.
#[derive(Clone)]
pub(super) struct ReplaceRun {
    pub(super) root: Location,
    pub(super) run_id: String,
    pub(super) keep: u32,
    pub(super) commits: Commits,
    /// A test's crash (`RunOptions::stop`).
    pub(super) stop: Option<Stop>,
}

pub(super) async fn write_model(ctx: &SessionContext, build: &Build) -> Result<Written> {
    let Build {
        model,
        out,
        refresh,
        replace,
        job,
    } = build;
    let full_refresh = refresh.full_refresh || refresh.restart;
    let plans = &refresh.plans;
    let (name, root) = (&model.name, &replace.root);
    let staging = staging_output(root, name);
    // Left behind by a run that was interrupted.
    staging.remove(ctx).await?;
    let write = if out.scheme().is_some() && model.writes_directory() {
        let (run_id, commits) = (&replace.run_id, &replace.commits);
        Some(Write::begin(ctx, model, out, &staging, run_id, commits, replace.stop).await?)
    } else {
        None
    };
    let target = Target {
        out,
        staging: &staging,
        write,
    };
    let listed = target.listed();
    let df = match job {
        Some(job) => ctx.read_table(job.rows().await?)?,
        None => vars::bind(
            ctx.sql(&model.sql)
                .await
                .with_context(|| format!("planning model '{name}'"))?,
            model,
        )?,
    };
    check_columns(model, &df)?;
    check_bloom_columns(model, &df)?;
    check_parquet_columns(model, &df)?;

    let incremental = matches!(model.materialization, Materialization::Incremental { .. });
    let has_output = incremental && has_rows(ctx, out, listed).await?;
    // A refresh model is never rebuilt as a whole once it has an output.
    if let (true, Some(tiers)) = (has_output, &model.refresh) {
        check_append_schema(ctx, model, out, &df, listed).await?;
        return refresh_partitions(ctx, model, df, &target, tiers, refresh).await;
    }
    let existing = has_output && !full_refresh;
    // A merge rewrites the whole output, so it is not an append.
    let append = existing && model.unique_key.is_empty();
    if let (true, Some(days)) = (append, model.lookback_days) {
        check_append_schema(ctx, model, out, &df, listed).await?;
        return rewrite_window(ctx, model, df, &target, days, plans).await;
    }
    let df = match &model.materialization {
        Materialization::Incremental { updated_at } if !model.unique_key.is_empty() => {
            merged_rows(ctx, model, df, &target, updated_at, existing, plans).await?
        }
        Materialization::Incremental { updated_at } if append => {
            let watermark = max_value(ctx, model, out, updated_at, listed).await?;
            check_append_schema(ctx, model, out, &df, listed).await?;
            df.filter(newer_than(updated_at, watermark, false))?
        }
        _ => {
            if let Some(setting) = date_setting(model) {
                check_no_null_days(&df, model, setting).await?;
            }
            df
        }
    };

    let staged = async {
        let rows = write_staged(df.clone(), model, &staging, plans, "write").await?;
        if rows == 0 && !append && model.writes_directory() {
            write_empty(df, model, &staging).await?;
        }
        Ok::<_, anyhow::Error>(rows)
    };
    let rows = match staged.await {
        Ok(rows) => rows,
        Err(e) => {
            let e = e.context(format!("writing model '{name}'"));
            return Err(match staging.remove(ctx).await {
                Ok(()) => e,
                Err(cleanup) => e.context(format!("and could not remove {staging}: {cleanup:#}")),
            });
        }
    };
    if let (true, Some(write)) = (append, &target.write) {
        write.commit(|_| false).await?;
    } else if append {
        staging.move_into(ctx, out).await?;
    } else if let Err(e) = match &target.write {
        Some(write) => write.replace(root).await,
        None => {
            snapshot::replace(
                ctx,
                root,
                name,
                model.writes_directory(),
                &staging,
                (&replace.run_id, replace.keep),
            )
            .await
        }
    } {
        // A stop is a test's crash: nothing is cleaned up after it.
        if remote_output::is_stop(&e) {
            return Err(e);
        }
        let e = e.context(format!("replacing the output of model '{name}'"));
        return Err(match staging.remove(ctx).await {
            Ok(()) => e,
            Err(cleanup) => e.context(format!("and could not remove {staging}: {cleanup:#}")),
        });
    }
    if model.refresh.is_some() {
        // The first run: every partition written is new, so checked and rewritten.
        let listed = replace.commits.list(name).await;
        let listed = listed.as_deref();
        let days = match has_data(ctx, out, listed).await? {
            true => existing_days(ctx, model, out, listed).await?,
            false => BTreeSet::new(),
        };
        let partitions = days.len() as u64;
        return Ok(Written::Refreshed {
            rows,
            checked: partitions,
            rewrote: partitions,
            partitions,
            refreshed: days.iter().map(|d| (day_text(*d), refresh.now)).collect(),
            had_output: false,
        });
    }
    Ok(if append {
        Written::Appended(rows)
    } else {
        Written::Rebuilt(rows)
    })
}
