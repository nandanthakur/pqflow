//! Leaving bad rows out of an output and keeping them in a file of their own,
//! `<output_dir>/.quarantine/<model>.parquet` (`project/quarantine` says which rows are bad).
//!
//! `Aside::split` adds a last step to a model's query (`split`): as its rows pass, the bad ones go to a
//! staged file and only the good ones on to the output. So the SELECT runs once, and no more
//! than a row group of bad rows is in memory. A batch without a bad row passes as it is.
//!
//! `Aside::put_whole` and `put_appended` put the staged file in place, always before the output
//! changes, and after the tests that decide about it (`replace = "after_tests"`). An append
//! finds its new rows by the newest `updated_at` of the output. Were the output first, a run
//! that is killed in between would leave bad rows behind that no later run reads. This way
//! round, the next run reads the same rows again, and replaces those that the quarantine
//! has from after that newest `updated_at`.
//!
//! The file is there while the model has a check with this severity, also without a row.

mod split;

pub(crate) use crate::outputs::quarantine::split::Quarantined;

use crate::events::event::Events;
use crate::outputs::output_types::read_output;
use crate::outputs::quarantine::split::{
    bad_schema, good_rows, Rules, Split, Writer, CHECKS, RUN_ID,
};
use crate::outputs::remote_output::{is_stop, stop_at, Stop};
use crate::project::dag::Model;
use crate::project::output_paths::{quarantine_dir, quarantine_file};
use crate::storage::location::Location;
use crate::util::column_types::portable_types;
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::file_copy::copy_to;
use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{Int64Type, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::file_format::format_as_file_type;
use datafusion::datasource::file_format::parquet::ParquetFormatFactory;
use datafusion::functions::expr_fn::least;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::parquet::arrow::AsyncArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::*;
use object_store::buffered::BufWriter;
use std::sync::Arc;
use tokio::io::AsyncWrite;

/// One model's rows in quarantine, while a run writes its output.
pub(crate) struct Aside<'a> {
    ctx: &'a SessionContext,
    model: &'a Model,
    run_id: &'a str,
    stop: Option<Stop>,
    dir: Location,
    file: Location,
    staged: Location,
    split: Option<Arc<Split>>,
    /// What the file holds, once it is in place.
    held: Option<Quarantined>,
}

/// Which rows of the quarantine an append has read again.
pub(crate) struct Again<'m> {
    pub(crate) updated_at: &'m str,
    /// The condition of a row that is new to the output.
    pub(crate) is_new: Expr,
    /// `None` if the SELECT reads every new row each time. Otherwise, as with a day per run, what
    /// it wrote to the output, if anything: only rows with an `updated_at` that it read are replaced.
    pub(crate) written: Option<Option<DataFrame>>,
}

impl<'a> Aside<'a> {
    pub(crate) fn begin(
        ctx: &'a SessionContext,
        model: &'a Model,
        root: &Location,
        run_id: &'a str,
        stop: Option<Stop>,
    ) -> Self {
        let dir = quarantine_dir(root);
        Self {
            ctx,
            model,
            run_id,
            stop,
            file: quarantine_file(root, &model.name),
            staged: dir.join(&format!(".{}.staging.parquet", model.name)),
            dir,
            split: None,
            held: None,
        }
    }

    /// The good rows of `df`, which can be read once. The bad ones are staged meanwhile.
    pub(crate) async fn split(&mut self, df: DataFrame) -> Result<DataFrame> {
        let rules = &self.model.quarantine.rules;
        if rules.is_empty() {
            return Ok(df);
        }
        let df = portable_types(df)?;
        let rules = self.planned(&df)?;
        let bad_schema = bad_schema(df.schema().as_arrow());
        let writer = self.writer(&bad_schema).await?;
        let split = Arc::new(Split::new(rules, bad_schema, self.run_id, writer));
        self.split = Some(split.clone());
        Ok(good_rows(df, split))
    }

    /// The conditions of the checks, for the rows of `df`.
    fn planned(&self, df: &DataFrame) -> Result<Rules> {
        let name = &self.model.name;
        let has = |column: &str| df.schema().has_column_with_unqualified_name(column);
        if let Some(own) = [CHECKS, RUN_ID].into_iter().find(|c| has(c)) {
            bail!("model '{name}' has a column named '{own}', which its rows in quarantine get");
        }
        let mut planned = Rules::new();
        for rule in &self.model.quarantine.rules {
            if !has(&rule.column) {
                let e = anyhow!(
                    "[tests.{name}] has a check of '{}', which is not one of the model's columns",
                    rule.column
                );
                return Err(ErrorKind::InvalidProject.error(e));
            }
            let is_bad = df
                .parse_sql_expr(&rule.bad_row)
                .and_then(|is_bad| self.ctx.create_physical_expr(is_bad, df.schema()))
                .with_context(|| format!("planning the checks of model '{name}'"))
                .of_kind(ErrorKind::Sql)?;
            planned.push((rule.name(), is_bad));
        }
        Ok(planned)
    }

    /// A writer to the staged file, in place of what an earlier try left there.
    async fn writer(&self, schema: &SchemaRef) -> Result<Writer> {
        let to: Box<dyn AsyncWrite + Unpin + Send> = match self.staged.local_path() {
            Some(path) => {
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir)
                        .with_context(|| format!("creating {}", dir.display()))?;
                }
                let file = tokio::fs::File::create(path).await;
                Box::new(file.with_context(|| format!("creating {}", path.display()))?)
            }
            // The object appears when the writer is closed.
            None => {
                let (store, path) = self.staged.store(self.ctx)?;
                Box::new(BufWriter::new(store, path))
            }
        };
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        Ok(AsyncArrowWriter::try_new(
            to,
            schema.clone(),
            Some(properties),
        )?)
    }

    /// Fail if too many rows are bad for a build of the whole output, once all are staged.
    /// Nothing is in place yet: the new output may still fail its tests (`put_whole`).
    pub(crate) async fn check_whole(&mut self) -> Result<()> {
        let Some(split) = self.split.take() else {
            return Ok(());
        };
        let (read, bad) = split.finish().await?;
        self.check_amount(read, &bad, bad.rows, true)?;
        self.held = Some(bad);
        Ok(())
    }

    /// Put the bad rows in place of all that there are, after `check_whole` and before the
    /// output changes.
    pub(crate) async fn put_whole(&self) -> Result<()> {
        match self.held {
            Some(_) => self.replace().await,
            None => Ok(()),
        }
    }

    /// Put the bad rows of an append in place, once all rows are staged and before the output
    /// changes. They replace those that this run read `again`. Fails, and changes nothing, when
    /// too many are bad.
    pub(crate) async fn put_appended(&mut self, again: Again<'_>) -> Result<()> {
        let Some(split) = self.split.take() else {
            return Ok(());
        };
        let (read, bad) = split.finish().await?;
        if !self.file.is_file(self.ctx).await? {
            self.check_amount(read, &bad, bad.rows, false)?;
            self.held = Some(bad);
            return self.replace().await;
        }
        let saved = self.read(&self.file).await?;
        let rest = match &again.written {
            None => saved.clone().filter(again.is_new.clone().is_not_true())?,
            Some(written) => {
                let bad = self.read(&self.staged).await?;
                let read = written.iter().cloned().chain([bad]);
                without_read(saved.clone(), read, &again)?
            }
        };
        let kept = counted(rest.clone())
            .await
            .with_context(|| self.reading())?;
        let all = saved.clone().count().await;
        let known = all.with_context(|| self.reading())? as u64 - kept.rows;
        // A bad row is read each time until a good one is newer. It counts when it is new.
        let old = match self.model.quarantine.max {
            Some(_) if known > 0 && bad.rows > 0 => {
                let saved = saved.filter(again.is_new.clone())?;
                let staged = self.read(&self.staged).await?;
                in_both(saved, staged, again.updated_at)
                    .await
                    .with_context(|| self.reading())?
            }
            _ => 0,
        };
        self.check_amount(read - old, &bad, bad.rows - old, false)?;
        let changes = bad.rows + known > 0;
        let has_rest = kept.rows > 0;
        self.held = Some(kept.and(bad));
        if !changes {
            return self.staged.remove(self.ctx).await;
        }
        if has_rest {
            let added = self.read(&self.staged).await?;
            let merged = self.merged();
            let format = Arc::new(ParquetFormatFactory::new());
            let rows = rest.union_by_name(added)?;
            copy_to(
                rows,
                &merged.url(),
                format_as_file_type(format),
                Some(true),
                vec![],
            )
            .await
            .with_context(|| format!("adding to the quarantine of '{}'", self.model.name))?;
            merged.rename_to(self.ctx, &self.staged).await?;
        }
        self.replace().await
    }

    /// The rows that stay and the new ones, before they are the staged file.
    fn merged(&self) -> Location {
        self.dir
            .join(&format!(".{}.merged.parquet", self.model.name))
    }

    async fn replace(&self) -> Result<()> {
        self.staged
            .rename_to(self.ctx, &self.file)
            .await
            .with_context(|| format!("replacing the quarantine of model '{}'", self.model.name))?;
        stop_at(self.stop, Stop::AfterQuarantine)
    }

    /// Fail if `new` of the `read` rows, or all when that leaves the output without any
    /// (`replaces_all`), are more than the model accepts.
    fn check_amount(
        &self,
        read: u64,
        bad: &Quarantined,
        new: u64,
        replaces_all: bool,
    ) -> Result<()> {
        let name = &self.model.name;
        let before = "its output and its quarantine are as they were before";
        if replaces_all && read > 0 && new == read {
            bail!(
                "every row of model '{name}' would go into quarantine ({}); {before}",
                bad.text()
            );
        }
        match self.model.quarantine.max {
            Some(max) if !max.allows(new, read) => bail!(
                "{new} of {read} rows of model '{name}' would go into quarantine ({}), more than \
                 max_quarantined = {} allows; {before}",
                bad.text(),
                max.text()
            ),
            _ => Ok(()),
        }
    }

    /// Once the output is in place: what is in quarantine now. The file of a model without a
    /// check goes. `appends` says that the output doesn't have the rows that were in it.
    pub(crate) async fn settle(self, appends: bool) -> Result<Option<Quarantined>> {
        if !self.model.quarantine.rules.is_empty() || !self.file.is_file(self.ctx).await? {
            return Ok(self.held);
        }
        let rows = self.read(&self.file).await?.count().await?;
        self.file.remove(self.ctx).await?;
        if appends && rows > 0 {
            let name = &self.model.name;
            Events::of(self.ctx).warn(format!(
                "model '{name}' has no check with severity = \"quarantine\" any more, so its \
                 {rows} rows in quarantine were removed; run `pqflow run --select {name} \
                 --full-refresh` to read them again"
            ));
        }
        Ok(None)
    }

    /// Remove what is staged after the failure `e`, and give `e` back, as
    /// `OutputWrite::discard` does.
    pub(crate) async fn discard(self, e: anyhow::Error) -> anyhow::Error {
        if is_stop(&e) || self.model.quarantine.rules.is_empty() {
            return e;
        }
        for staged in [self.merged(), self.staged.clone()] {
            if let Err(c) = staged.remove(self.ctx).await {
                return e.context(format!("and could not remove {staged}: {c:#}"));
            }
        }
        e
    }

    async fn read(&self, file: &Location) -> Result<DataFrame> {
        read(self.ctx, file).await.with_context(|| self.reading())
    }

    fn reading(&self) -> String {
        format!("reading the quarantine of model '{}'", self.model.name)
    }
}

async fn read(ctx: &SessionContext, file: &Location) -> Result<DataFrame> {
    Ok(read_output(ctx, &file.url(), ParquetReadOptions::default()).await?)
}

/// The rows of `saved` but those that are new to the output and have the `updated_at` of one that
/// was `read`.
fn without_read(
    saved: DataFrame,
    read: impl Iterator<Item = DataFrame>,
    again: &Again<'_>,
) -> Result<DataFrame> {
    let time = "__pqflow_updated_at";
    read.map(|df| Ok(df.select(vec![ident(again.updated_at).alias(time)])?))
        .try_fold(saved, |saved, times: Result<DataFrame>| {
            let is_new = Some(again.is_new.clone());
            let on = [again.updated_at];
            Ok(saved.join(times?, JoinType::LeftAnti, &on, &[time], is_new)?)
        })
}

/// How many rows of `new` are in `old` too, by their `updated_at`, which is what makes a row new
/// to an append. The other columns can differ for the same row, as `now()` does. A row that is
/// there twice counts twice.
async fn in_both(old: DataFrame, new: DataFrame, updated_at: &str) -> Result<u64> {
    // No column of a model has these names.
    let (in_old, in_new) = (CHECKS, RUN_ID);
    let by = vec![ident(updated_at)];
    let marked = |df: DataFrame, is_old: i64| {
        let marks = [lit(is_old).alias(in_old), lit(1 - is_old).alias(in_new)];
        df.select(by.iter().cloned().chain(marks).collect::<Vec<_>>())
    };
    let counts = vec![
        sum(ident(in_old)).alias(in_old),
        sum(ident(in_new)).alias(in_new),
    ];
    let both = marked(old, 1)?
        .union(marked(new, 0)?)?
        .aggregate(by.clone(), counts)?
        .aggregate(vec![], vec![sum(least(vec![ident(in_old), ident(in_new)]))])?
        .collect()
        .await?;
    let batch = both.first().context("a sum has one row")?;
    let sum = batch.column(0).as_primitive::<Int64Type>();
    Ok(sum.value(0).unsigned_abs())
}

/// The rows in quarantine in `df`, by their checks.
async fn counted(df: DataFrame) -> Result<Quarantined> {
    let groups = df
        .aggregate(vec![ident(CHECKS)], vec![count(lit(1)).alias("n")])?
        .collect()
        .await?;
    let mut counts = Quarantined::default();
    for batch in &groups {
        let rows = batch.column(1).as_primitive::<Int64Type>();
        for row in 0..batch.num_rows() {
            let checks = array_value_to_string(batch.column(0), row)?;
            counts.add(&checks, rows.value(row).unsigned_abs());
        }
    }
    Ok(counts)
}

/// What earlier runs put into quarantine; `None` for a model without such a check, and for one
/// that was not built with it yet.
pub(crate) async fn saved(
    ctx: &SessionContext,
    root: &Location,
    model: &Model,
) -> Result<Option<Quarantined>> {
    let file = quarantine_file(root, &model.name);
    if model.quarantine.rules.is_empty() || !file.is_file(ctx).await? {
        return Ok(None);
    }
    let counts = async { counted(read(ctx, &file).await?).await };
    let counts = counts
        .await
        .with_context(|| format!("reading the quarantine of model '{}'", model.name))?;
    Ok(Some(counts))
}
