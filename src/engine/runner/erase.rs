//! `erase_when`: forgetting a key for good, such as a person who asks for it.
//!
//! A row that meets it is a **mark**: every row of its key up to the time of the mark goes, from
//! what the run reads, from the output, and with them the mark itself. A newer row of the key is
//! kept, so a full refresh, which reads the mark again, doesn't take what came after it.
//!
//! The order makes a crash safe. The snapshots with the key are deleted once the new output is
//! staged and before it is put in place: the marks aren't in the output, so until then the next
//! run reads them again. The rows in quarantine go before both. The output that is replaced isn't kept as a snapshot. A published table
//! is replaced whole, which the next run does too if this one doesn't get there.

use crate::engine::runner::merge::{check_keys, condition};
use crate::engine::runner::partitions::RefreshRun;
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::output_types::read_output;
use crate::outputs::row_cache::cache_rows;
use crate::outputs::snapshot::{remove_unusable, snapshot_dir, snapshot_ids, stored};
use crate::project::dag::Model;
use crate::storage::location::Location;
use anyhow::{bail, Context, Result};
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::prelude::*;

/// What the names of the columns that this module adds, and never writes, start with.
const OWN: &str = "__pqflow_erase_";

/// The keys to erase, each with the time of its newest mark.
pub(super) struct Marks<'a> {
    model: &'a Model,
    updated_at: &'a str,
    rows: DataFrame,
}

/// `rows`, which a run has read, without those to erase, and the marks if there are any.
pub(super) async fn take_marks<'a>(
    model: &'a Model,
    rows: DataFrame,
    updated_at: &'a str,
    plans: &Plans,
) -> Result<(DataFrame, Option<Marks<'a>>)> {
    let Some(when) = &model.erase_when else {
        return Ok((rows, None));
    };
    let fields = rows.schema().fields();
    if let Some(field) = fields.iter().find(|f| f.name().starts_with(OWN)) {
        bail!(
            "model '{}' has a column named '{}', and erase_when uses names like it",
            model.name,
            field.name()
        );
    }
    check_keys(model, &rows).await?;
    let is_mark = condition(model, &rows, "erase_when", when)?.is_true();
    let own = own_keys(model);
    let keys = model.unique_key.iter().zip(&own);
    let marks = rows.clone().filter(is_mark)?.aggregate(
        keys.map(|(key, own)| ident(key).alias(own)).collect(),
        vec![max(ident(updated_at)).alias(own_time(model))],
    )?;
    let marks = cache_rows(marks, plans)
        .await
        .with_context(|| format!("finding what to erase from model '{}'", model.name))?;
    if marks.clone().count().await? == 0 {
        return Ok((rows, None));
    }
    let marks = Marks {
        model,
        updated_at,
        rows: marks,
    };
    Ok((marks.without(rows)?, Some(marks)))
}

fn own_keys(model: &Model) -> Vec<String> {
    let count = model.unique_key.len();
    (0..count).map(|i| format!("{OWN}{i}")).collect()
}

fn own_time(model: &Model) -> String {
    format!("{OWN}{}", model.unique_key.len())
}

impl Marks<'_> {
    /// `rows` without those that a mark erases.
    pub(super) fn without(&self, rows: DataFrame) -> Result<DataFrame> {
        self.join(rows, JoinType::RightAnti)
    }

    fn join(&self, rows: DataFrame, kind: JoinType) -> Result<DataFrame> {
        let own = own_keys(self.model);
        let own: Vec<&str> = own.iter().map(String::as_str).collect();
        let keys: Vec<&str> = self.model.unique_key.iter().map(String::as_str).collect();
        let (time, mark) = (ident(self.updated_at), ident(own_time(self.model)));
        let is_before = (time.clone().is_null())
            .or(mark.clone().is_null())
            .or(time.lt_eq(mark));
        // The marks go into the join's hash table: they are few.
        let marks = self.rows.clone();
        Ok(marks.join(rows, kind, &own, &keys, Some(is_before))?)
    }

    /// Whether the columns of `rows` say what to erase. Those of a file from before they had these
    /// names don't.
    pub(super) fn can_look_in(&self, rows: &DataFrame) -> bool {
        let has = |column: &str| rows.schema().has_column_with_unqualified_name(column);
        has(self.updated_at) && self.model.unique_key.iter().all(|key| has(key))
    }

    /// How many keys of `rows` have something to erase. `None` if its columns don't say.
    async fn keys_in(&self, rows: DataFrame) -> Result<Option<usize>> {
        match self.can_look_in(&rows) {
            true => Ok(Some(self.erased_keys(rows)?.distinct()?.count().await?)),
            false => Ok(None),
        }
    }

    fn erased_keys(&self, rows: DataFrame) -> Result<DataFrame> {
        let keys: Vec<&str> = self.model.unique_key.iter().map(String::as_str).collect();
        Ok(self
            .join(rows, JoinType::RightSemi)?
            .select_columns(&keys)?)
    }

    /// `keys`, the number that `check_output` has found, with those that only the rows in
    /// quarantine have, `aside`.
    pub(super) async fn and_keys_aside(
        &self,
        ctx: &SessionContext,
        output: &Output<'_>,
        keys: Option<usize>,
        aside: DataFrame,
    ) -> Result<Option<usize>> {
        if aside.clone().count().await? == 0 {
            return Ok(keys);
        }
        if !self.can_look_in(&aside) {
            return Ok(None);
        }
        let mut erased = self.erased_keys(aside)?;
        if keys != Some(0) {
            let rows = output.read(ctx).await?;
            if !self.can_look_in(&rows) {
                return Ok(None);
            }
            erased = self.erased_keys(rows)?.union(erased)?;
        }
        Ok(Some(erased.distinct()?.count().await?))
    }

    /// How many keys of the output, which has rows, the run erases.
    pub(super) async fn check_output(
        &self,
        ctx: &SessionContext,
        output: &Output<'_>,
        refresh: &RefreshRun,
    ) -> Result<Option<usize>> {
        let name = &self.model.name;
        let rows = output.read(ctx).await?;
        let erased = self.keys_in(rows.clone()).await;
        let erased = erased.with_context(|| format!("finding what model '{name}' erases"))?;
        // One key can be all there is. Several are more often a wrong condition.
        if refresh.full_refresh || erased.is_none_or(|keys| keys < 2) {
            return Ok(erased);
        }
        if self.without(rows)?.limit(0, Some(1))?.count().await? == 0 {
            bail!(
                "erase_when of model '{name}' would erase every row of its output, and the \
                 snapshots; if that is right, {}run `pqflow run --select {name} --full-refresh`",
                self.model.before_full_refresh()
            );
        }
        Ok(erased)
    }

    /// Delete the model's snapshots that have a key to erase, and say how many.
    pub(super) async fn delete_snapshots(
        &self,
        ctx: &SessionContext,
        root: &Location,
    ) -> Result<usize> {
        let name = &self.model.name;
        // Before the others are read, which fails for one of these.
        remove_unusable(ctx, root, name)
            .await
            .with_context(|| format!("deleting unusable snapshots of model '{name}'"))?;
        let mut deleted = 0;
        for id in snapshot_ids(ctx, root, name).await? {
            let dir = snapshot_dir(root, name, &id);
            if self.is_in(ctx, &dir).await.with_context(|| {
                format!("looking for what model '{name}' erases in its snapshot {dir}")
            })? {
                dir.remove(ctx).await?;
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    async fn is_in(&self, ctx: &SessionContext, snapshot: &Location) -> Result<bool> {
        let model = self.model;
        for (entry, stored) in stored(ctx, snapshot, &model.name).await? {
            let is_directory = entry == model.name;
            let rows = match is_directory == model.writes_directory() {
                true => Output::new(model, stored, None).read(ctx).await?,
                // From before the model had partitions, or none.
                false => {
                    let end = if is_directory { "/" } else { "" };
                    let url = format!("{}{end}", stored.url());
                    read_output(ctx, &url, ParquetReadOptions::default()).await?
                }
            };
            // One that doesn't say may have the key.
            if self.keys_in(rows).await? != Some(0) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
