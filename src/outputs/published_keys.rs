//! The keys that a destination may have, for one where a failed publish can leave some of its
//! rows: `<output_dir>/.published/<model>-<target>.parquet`, with the columns of the key.
//!
//! What such a destination has to delete can't be kept as a list of what went away: a run that
//! fails would have to save it together with the output, and `--full-refresh`, a changed variable
//! and a rollback replace an output without looking for deleted rows. So this keeps the
//! opposite, and compares it with the output there is:
//!
//! 1. Before anything is sent, `add` puts the output's keys in the file.
//! 2. Those in the file that the output doesn't have are the ones to delete.
//! 3. Once all has arrived, `settle` leaves only the output's.
//!
//! A run that dies anywhere in between leaves a file with every key that the destination may have.
//! No file is the same as one without keys.

use crate::outputs::executed_plans::Plans;
use crate::outputs::row_cache::cache_rows;
use crate::storage::location::Location;
use crate::util::column_types::portable_types;
use crate::util::file_copy::copy_to;
use anyhow::{Context, Result};
use datafusion::common::DFSchema;
use datafusion::datasource::file_format::format_as_file_type;
use datafusion::datasource::file_format::parquet::ParquetFormatFactory;
use datafusion::functions_aggregate::expr_fn::sum;
use datafusion::prelude::*;
use std::sync::Arc;

/// The directory under `output_dir`. The dot keeps it from being any model's output.
const PUBLISHED_DIR: &str = ".published";

/// Name of the column that says where a key was found; it is never written.
const SIDES: &str = "__pqflow_sides";
const IN_FILE: i64 = 1;
const IN_OUTPUT: i64 = 2;

pub(crate) fn published_dir(root: &Location) -> Location {
    root.join(PUBLISHED_DIR)
}

pub(crate) struct PublishedKeys<'a> {
    ctx: &'a SessionContext,
    file: Location,
    staged: Location,
    columns: Vec<&'a str>,
    /// The keys of the output.
    output: DataFrame,
}

/// What `PublishedKeys::add` found.
pub(crate) struct Gone {
    /// The keys that the destination may have and the output doesn't.
    pub(crate) keys: DataFrame,
    /// The output's keys have another type than those in the file, so all of these are in `keys`.
    /// Then all rows have to be written: a key can be the same one for the destination.
    pub(crate) has_new_type: bool,
    is_empty: bool,
}

impl<'a> PublishedKeys<'a> {
    /// `target` names the place that `output`, the rows of `model`, go to.
    pub(crate) fn new(
        ctx: &'a SessionContext,
        root: &Location,
        (model, target): (&str, &str),
        output: &DataFrame,
        columns: &'a [String],
    ) -> Result<Self> {
        let folder = published_dir(root);
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        Ok(Self {
            ctx,
            file: folder.join(&format!("{model}-{target}.parquet")),
            staged: folder.join(&format!(".{model}-{target}.staging")),
            output: portable_types(output.clone().select_columns(&columns)?)?,
            columns,
        })
    }

    /// Put the output's keys in the file, and find those that went away.
    pub(crate) async fn add(&self) -> Result<Gone> {
        let kept = self.read().await?;
        let Some(kept) = kept else {
            self.write(self.output.clone()).await?;
            return Ok(Gone {
                keys: self.output.clone().limit(0, Some(0))?,
                has_new_type: false,
                is_empty: true,
            });
        };
        if !self.has_types_of(&kept) {
            // One file can't have both types. It stays until all has arrived, so what is missed is
            // a row that only a failed publish sent, and that is gone by the next one.
            return Ok(Gone {
                keys: cache_rows(kept, &Plans::default()).await?,
                has_new_type: true,
                is_empty: false,
            });
        }
        let differ = self.on_one_side(&kept).await?;
        let of = |side| {
            let keys = differ.clone().filter(ident(SIDES).eq(lit(side)))?;
            keys.select_columns(&self.columns)
        };
        let (gone, new) = (of(IN_FILE)?, of(IN_OUTPUT)?);
        if !is_empty(&new).await? {
            self.write(kept.union(new)?).await?;
        }
        Ok(Gone {
            is_empty: is_empty(&gone).await?,
            keys: gone,
            has_new_type: false,
        })
    }

    /// Leave only the output's keys, now that the destination has no other.
    pub(crate) async fn settle(&self, gone: &Gone) -> Result<()> {
        match gone.is_empty {
            true => Ok(()),
            false => self.write(self.output.clone()).await,
        }
    }

    async fn read(&self) -> Result<Option<DataFrame>> {
        if !self.file.exists(self.ctx).await? {
            return Ok(None);
        }
        let options = ParquetReadOptions::default();
        let rows = self.ctx.read_parquet(self.file.url(), options).await;
        let rows = rows.with_context(|| format!("reading {}", self.file))?;
        Ok(Some(rows.select_columns(&self.columns)?))
    }

    fn has_types_of(&self, kept: &DataFrame) -> bool {
        let (kept, output) = (kept.schema().fields(), self.output.schema().fields());
        kept.iter().zip(output).all(|(kept, output)| {
            DFSchema::datatype_is_logically_equal(kept.data_type(), output.data_type())
        })
    }

    /// The keys that only one of the file and the output has, with which one in `SIDES`. Read now,
    /// as `write` replaces the file. This groups the keys of both, where a join would hold those
    /// of one side in memory: with a memory limit, groups go to temporary files.
    async fn on_one_side(&self, kept: &DataFrame) -> Result<DataFrame> {
        let on = |keys: &DataFrame, side: i64| keys.clone().with_column(SIDES, lit(side));
        let both = on(kept, IN_FILE)?.union(on(&self.output, IN_OUTPUT)?)?;
        let keys = self.columns.iter().map(|column| ident(*column)).collect();
        let sides = sum(ident(SIDES)).alias(SIDES);
        let sides = both.aggregate(keys, vec![sides])?;
        let differ = sides.filter(ident(SIDES).lt(lit(IN_FILE + IN_OUTPUT)))?;
        cache_rows(differ, &Plans::default()).await
    }

    /// Replace the file in one step. Without keys, DataFusion writes no file.
    async fn write(&self, keys: DataFrame) -> Result<()> {
        if let Some(folder) = self.file.local_path().and_then(|file| file.parent()) {
            std::fs::create_dir_all(folder)
                .with_context(|| format!("creating {}", folder.display()))?;
        }
        self.staged.remove(self.ctx).await?;
        let format = format_as_file_type(Arc::new(ParquetFormatFactory::new()));
        let url = self.staged.url();
        let (rows, _) = copy_to(keys, &url, format, Some(true), Vec::new())
            .await
            .with_context(|| format!("writing {}", self.staged))?;
        if rows == 0 {
            self.staged.remove(self.ctx).await?;
            return self.file.remove(self.ctx).await;
        }
        self.staged.rename_to(self.ctx, &self.file).await
    }
}

async fn is_empty(rows: &DataFrame) -> Result<bool> {
    Ok(rows.clone().limit(0, Some(1))?.count().await? == 0)
}
