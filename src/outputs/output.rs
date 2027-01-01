//! A model's output: where it is, whether it is built, and reading it.
//!
//! `Output` is the one place that knows what counts as built, and that a directory in
//! remote storage is only the objects the run state lists. `output_write` replaces outputs.

use crate::outputs::local_output;
use crate::outputs::output_types::{read_output, register_output};
use crate::outputs::partition_types;
use crate::outputs::remote_output::{self, listed_objects, Commits};
use crate::outputs::state::State;
use crate::project::dag::Model;
use crate::project::loaded::Loaded;
use crate::project::output_paths::{model_output, output_url};
use crate::project::vars;
use crate::storage::location::Location;
use crate::storage::parquet_footer::read_footer;
use anyhow::{bail, Context, Result};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::prelude::*;

/// The output of one model that has one (not a view), built or not.
#[derive(Debug, Clone)]
pub(crate) struct Output<'a> {
    pub(crate) model: &'a Model,
    pub(crate) location: Location,
    /// The objects a directory in remote storage consists of, once recorded.
    /// Everything else under its path is left alone.
    listed: Option<Vec<String>>,
    /// It is read from the `output_dir` of another run, whose state isn't this one's.
    is_elsewhere: bool,
}

impl<'a> Output<'a> {
    /// `listed` is ignored for a single file: a model that wrote a directory
    /// before may still have a list.
    pub(crate) fn new(model: &'a Model, location: Location, listed: Option<Vec<String>>) -> Self {
        Self {
            model,
            location,
            listed: listed.filter(|_| model.writes_directory()),
            is_elsewhere: false,
        }
    }

    /// The output as the run state has it.
    pub(crate) fn saved(loaded: &Loaded, state: &State, model: &'a Model) -> Result<Self> {
        if let Some(there) = loaded.elsewhere().get(&model.name) {
            return Ok(Self {
                is_elsewhere: true,
                ..Self::new(model, there.location.clone(), there.listed.clone())
            });
        }
        let listed = state.output_list(&model.name).map(<[_]>::to_vec);
        Ok(Self::new(model, model_output(loaded, model)?, listed))
    }

    /// The output as the models of this run have left it so far.
    pub(crate) fn recorded(model: &'a Model, location: &Location, commits: &Commits) -> Self {
        Self::new(model, location.clone(), commits.list(&model.name))
    }

    /// The cluster reads the objects itself.
    #[cfg(feature = "cluster")]
    pub(crate) fn listed(&self) -> Option<&[String]> {
        self.listed.as_deref()
    }

    /// Whether there is something to read. A directory without files (left by
    /// a lookback run that removed every partition) has no columns, so it is
    /// not built.
    pub(crate) async fn is_built(&self, ctx: &SessionContext) -> Result<bool> {
        if !self.model.writes_directory() {
            return self.location.exists(ctx).await;
        }
        Ok(match &self.listed {
            Some(list) => !listed_objects(ctx, &self.location, list).await?.is_empty(),
            None => !self.location.files(ctx).await?.is_empty(),
        })
    }

    /// `is_built`, but false for a directory whose run returned no rows. It is
    /// one file without any (`write_empty`), which the next run replaces as if
    /// there were no output, so what it holds then is what a first run would write.
    pub(crate) async fn has_rows(&self, ctx: &SessionContext) -> Result<bool> {
        match self.files(ctx).await?.as_slice() {
            [] => Ok(false),
            [(file, size)] => {
                let footer = read_footer(ctx, file, *size, PageIndexPolicy::Skip)
                    .await
                    .with_context(|| format!("counting the rows in {file}"))?;
                Ok(footer.file_metadata().num_rows() > 0)
            }
            _ => Ok(true),
        }
    }

    /// Every file of the output with its size; empty when it is not built.
    pub(crate) async fn files(&self, ctx: &SessionContext) -> Result<Vec<(Location, u64)>> {
        if let Some(list) = &self.listed {
            let objects = listed_objects(ctx, &self.location, list).await?;
            return Ok(objects
                .into_iter()
                .map(|(path, meta)| (self.location.join(&path), meta.size))
                .collect());
        }
        let Some(path) = self.location.local_path() else {
            let objects = self.location.object_metas(ctx).await?;
            return Ok(objects
                .into_iter()
                .map(|(object, meta)| (object, meta.size))
                .collect());
        };
        let files = match self.model.writes_directory() {
            true => self.location.files(ctx).await?,
            false if path.is_file() => vec![self.location.clone()],
            false => Vec::new(),
        };
        let mut sized = Vec::with_capacity(files.len());
        for file in files {
            let size = file.size(ctx).await?;
            sized.push((file, size));
        }
        Ok(sized)
    }

    /// Bytes in the output's files.
    pub(crate) async fn size(&self, ctx: &SessionContext) -> Result<u64> {
        match &self.listed {
            Some(list) => {
                let objects = listed_objects(ctx, &self.location, list).await?;
                Ok(objects.iter().map(|(_, meta)| meta.size).sum())
            }
            None => self.location.size(ctx).await,
        }
    }

    /// The output as a DataFrame. Partition columns come back from the
    /// directory names, in the types the files record (`partition_types`).
    pub(crate) async fn read(&self, ctx: &SessionContext) -> Result<DataFrame> {
        match &self.listed {
            Some(list) => {
                let table =
                    remote_output::listed_table(ctx, self.model, &self.location, list).await?;
                Ok(ctx.read_table(table)?)
            }
            None => {
                let options = self.read_options(ctx).await?;
                Ok(read_output(ctx, &output_url(self.model, &self.location), options).await?)
            }
        }
    }

    pub(crate) async fn count(&self, ctx: &SessionContext) -> Result<u64> {
        let rows = self
            .read(ctx)
            .await?
            .count()
            .await
            .with_context(|| format!("counting rows of model '{}'", self.model.name))?;
        Ok(rows as u64)
    }

    /// The largest `column` value in the output (NULL if none).
    pub(crate) async fn max_value(
        &self,
        ctx: &SessionContext,
        column: &str,
    ) -> Result<ScalarValue> {
        let batches = self
            .read(ctx)
            .await?
            .aggregate(vec![], vec![max(ident(column))])?
            .collect()
            .await
            .with_context(|| {
                format!("reading the newest {column} of model '{}'", self.model.name)
            })?;
        match batches.first() {
            Some(batch) if batch.num_rows() > 0 => {
                Ok(ScalarValue::try_from_array(batch.column(0), 0)?)
            }
            _ => Ok(ScalarValue::Null),
        }
    }

    /// Make the output queryable by the model's name. One that is not built
    /// is not registered, so what reads it fails to plan.
    ///
    /// `sorted` says the output was written with the model's current `sort_by`.
    /// Only then does a single-file table declare that order, so DataFusion can
    /// skip a sort; a stale output would otherwise be returned unsorted. A
    /// directory's files are sorted one by one, not across files, so it declares none.
    pub(crate) async fn register(&self, ctx: &SessionContext, sorted: bool) -> Result<()> {
        if !self.is_built(ctx).await? {
            return Ok(());
        }
        let model = self.model;
        let registering = || format!("registering model '{}'", model.name);
        if let Some(list) = &self.listed {
            let table = remote_output::listed_table(ctx, model, &self.location, list).await?;
            return ctx
                .register_table(model.name.as_str(), table)
                .map(drop)
                .with_context(registering);
        }
        let mut options = self.read_options(ctx).await.with_context(registering)?;
        let sorted = sorted && !self.is_elsewhere;
        if sorted && !model.writes_directory() && !model.sort_by.is_empty() {
            options = options.file_sort_order(vec![model.sort_exprs()]);
        }
        register_output(
            ctx,
            &model.name,
            &output_url(model, &self.location),
            options,
        )
        .await
        .with_context(registering)
    }

    async fn read_options(&self, ctx: &SessionContext) -> Result<ParquetReadOptions<'static>> {
        let partition_cols = partition_types::read(ctx, self.model, &self.location).await?;
        let mut options = ParquetReadOptions::default().table_partition_cols(partition_cols);
        // One file is read by its whole path, and while it is staged it has another ending.
        if !self.model.writes_directory() {
            options.file_extension = "";
        }
        Ok(options)
    }
}

/// A finished rebuild replaces the previous output, so stale partitions are
/// never read. The staged output is moved to the path of its layout: a
/// directory when `directory`, a `.parquet` file otherwise. Then the other
/// layout is removed, so a layout switch leaves no second copy. A directory that a
/// directory replaces is moved to `keep`, if given.
pub(crate) async fn swap_layout(
    ctx: &SessionContext,
    root: &Location,
    name: &str,
    directory: bool,
    staging: &Location,
    keep: Option<&Location>,
) -> Result<()> {
    let (dir, file) = (root.join(name), root.join(&format!("{name}.parquet")));
    // Without this there would be no output left.
    if !staging.exists(ctx).await? {
        bail!("nothing was written to {staging}");
    }
    if !directory {
        staging.rename_to(ctx, &file).await?;
        return dir.remove(ctx).await;
    }
    if dir.exists(ctx).await? {
        local_output::replace(ctx, root, name, staging, keep).await?;
    } else {
        staging.rename_to(ctx, &dir).await?;
    }
    file.remove(ctx).await
}

/// Plan a view's SQL and register it by name; it is read, not stored, so every
/// query sees the current rows of its inputs.
pub(crate) async fn register_view(ctx: &SessionContext, model: &Model) -> Result<()> {
    let df = vars::plan_model(ctx, model).await?;
    ctx.register_table(model.name.as_str(), df.into_view())
        .with_context(|| format!("registering view '{}'", model.name))?;
    Ok(())
}
