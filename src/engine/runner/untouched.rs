//! Skipping the readers of a model that was built anew with the same rows in all they use.
//!
//! When a model's SQL or settings have changed, but not its sources, its new output is compared
//! with the old one before it takes its place, in the columns that each reader used in its last
//! build. The rows are compared as they are and not in their order, which a parallel write
//! doesn't keep. Other builds cost nothing more: new rows in a source nearly always reach the
//! readers.
//!
//! A reader is skipped only if its SQL still means the same, which a new column can change, as
//! with `SELECT *`. What can't be told, or compared, builds it. That includes a reader outside
//! the selection, one that an older pqflow has built, and an output that becomes a folder or a
//! file, as the old one is then somewhere else.

use crate::engine::runner::prepare::Starting;
use crate::engine::runner::run_loop::Run;
use crate::outputs::output::Output;
use crate::outputs::state::{output_id, Inputs, Reader, Uses};
use crate::project::dag::{reads, Model};
use crate::project::settings::Materialization;
use crate::project::vars;
use anyhow::{Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::*;
use futures::StreamExt;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, PoisonError};

/// What a run knows about models that were built only because their definition has changed.
#[derive(Default)]
pub(super) struct Untouched {
    redefined: BTreeSet<String>,
    /// The models whose new output is the same to a reader, by the reader's name.
    same: BTreeMap<String, BTreeSet<String>>,
}

/// The readers that a new output is compared for, and those to which it is the same.
#[derive(Clone, Default)]
pub(super) struct Comparing {
    readers: Arc<Vec<Reader>>,
    same: Arc<Mutex<Vec<String>>>,
}

impl Comparing {
    /// Compare what a build has staged with the output that it is about to replace.
    pub(super) async fn compare(&self, ctx: &SessionContext, old: &Output<'_>, new: &Output<'_>) {
        if self.readers.is_empty() {
            return;
        }
        // Not an error of the build: without an answer the readers are built, as ever, and meet
        // what is wrong with the output themselves.
        let same = same_for(ctx, &self.readers, old, new).await;
        *self.same.lock().unwrap_or_else(PoisonError::into_inner) = same.unwrap_or_default();
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.same.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl<'a> Run<'a> {
    /// The readers to compare the new output of `model` for, which is about to be built.
    pub(super) async fn comparing(
        &mut self,
        model: &Model,
        inputs: &Inputs,
        output: &Output<'_>,
    ) -> Comparing {
        let redefined = &self.untouched.redefined;
        let is_redefined = model.materialization == Materialization::Table
            && !self.has_new_values(model)
            && (self.commits.state()).is_redefined(model, inputs, redefined);
        if !is_redefined {
            return Comparing::default();
        }
        self.untouched.redefined.insert(model.name.clone());
        let Some(id) = output_id(&self.ctx, &output.location).await else {
            return Comparing::default();
        };
        let mut readers = self.commits.state().readers_of(&model.name, &id);
        readers.retain(|reader| self.options.selects(&reader.name));
        Comparing {
            readers: Arc::new(readers),
            same: Arc::default(),
        }
    }

    /// What `model` uses of the models it reads, for the next run. They are registered.
    pub(super) async fn uses(&mut self, model: &Model, inputs: &Inputs) -> Option<Uses> {
        if inputs.is_measured_with_models() && model.refresh.is_none() {
            // The build says what is wrong with SQL that doesn't plan.
            return uses_of(&self.ctx, model).await.ok();
        }
        None
    }

    /// Note what a build that has ended found out.
    pub(super) fn note_untouched(&mut self, starting: &Starting<'a>) {
        let name = &starting.model.name;
        self.commits
            .state()
            .record_uses(name, starting.uses.clone());
        for reader in starting.comparing.take() {
            let same = self.untouched.same.entry(reader).or_default();
            same.insert(name.clone());
        }
    }

    /// Whether the models that `model` reads and that were built have left all it uses as it
    /// was, and nothing else has changed. The state then says that it was built from them.
    pub(super) async fn is_untouched(
        &mut self,
        model: &Model,
        inputs: &Inputs,
        output: &Output<'_>,
    ) -> Result<bool> {
        let Some(same) = self.untouched.same.get(&model.name).cloned() else {
            return Ok(false);
        };
        let may_skip = self.options.skip_up_to_date
            && !self.options.refreshes(model)
            && !self.has_new_values(model)
            && self.is_of_now(model)
            && reads(self.work.dag(), model)
                .tables
                .keys()
                .all(|read| !self.rebuilt.contains(*read) || same.contains(*read))
            && (self.commits.state()).is_up_to_date_but(model, inputs, &same);
        if !may_skip || !output.is_built(&self.ctx).await? {
            return Ok(false);
        }
        self.register_read(model).await?;
        let now = self.uses(model, inputs).await;
        let mut state = self.commits.state();
        if now.is_none() || now.as_ref() != state.uses(&model.name) {
            return Ok(false);
        }
        state.take_over(&model.name, inputs.clone());
        Ok(true)
    }
}

async fn uses_of(ctx: &SessionContext, model: &Model) -> Result<Uses> {
    let (state, plan) = vars::plan_model(ctx, model).await?.into_parts();
    // The optimizer leaves each scan only the columns that anything above it needs, so a new
    // column that a view or a `*` passes on without use isn't in the plan.
    let plan = state.optimize(&plan)?;
    let mut hasher = DefaultHasher::new();
    plan.display_indent().to_string().hash(&mut hasher);
    let mut columns: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            let fields = scan.projected_schema.fields().iter();
            let filters = scan.filters.iter().flat_map(Expr::column_refs);
            let used = fields
                .map(|field| field.name().clone())
                .chain(filters.map(|column| column.name.clone()));
            let table = scan.table_name.table().to_string();
            columns.entry(table).or_default().extend(used);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(Uses {
        plan: format!("{:016x}", hasher.finish()),
        columns,
    })
}

/// The readers for which `new` has the rows of `old`.
async fn same_for(
    ctx: &SessionContext,
    readers: &[Reader],
    old: &Output<'_>,
    new: &Output<'_>,
) -> Result<Vec<String>> {
    let (old, new) = (old.read(ctx).await?, new.read(ctx).await?);
    let type_in = |df: &DataFrame, column: &str| {
        let field = df.schema().field_with_unqualified_name(column).ok()?;
        Some(field.data_type().clone())
    };
    let has_all = |reader: &&Reader| {
        let mut columns = reader.columns.iter();
        columns.all(|c| type_in(&old, c).is_some_and(|was| type_in(&new, c) == Some(was)))
    };
    let readers: Vec<&Reader> = readers.iter().filter(has_all).collect();
    if readers.is_empty() {
        return Ok(Vec::new());
    }
    let (was, is) = tokio::try_join!(digests(old, &readers), digests(new, &readers))?;
    let same = readers.iter().zip(was.iter().zip(&is));
    Ok(same
        .filter(|(_, (was, is))| was == is)
        .map(|(reader, _)| reader.name.clone())
        .collect())
}

/// How many rows there are, and the sum of their hashes, so that their order doesn't matter.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Digest {
    rows: u64,
    sum: u128,
}

/// The digest of the columns of each of `readers`, from one look at the rows.
async fn digests(rows: DataFrame, readers: &[&Reader]) -> Result<Vec<Digest>> {
    let columns: BTreeSet<&String> = readers.iter().flat_map(|r| &r.columns).collect();
    // A reader that only counts uses no column, but a batch needs one to have rows.
    let one = lit(1i8).alias("\u{0}one");
    let select = columns.iter().map(|name| ident(name.as_str())).chain([one]);
    let rows = rows.select(select.collect::<Vec<Expr>>())?;
    let mut converters = Vec::with_capacity(readers.len());
    for reader in readers {
        let at: Vec<usize> = (columns.iter().enumerate())
            .filter(|(_, name)| reader.columns.contains(**name))
            .map(|(at, _)| at)
            .collect();
        let fields = at.iter().map(|at| {
            let data_type = rows.schema().field(*at).data_type();
            SortField::new(data_type.clone())
        });
        converters.push((RowConverter::new(fields.collect())?, at));
    }
    let mut digests = vec![Digest::default(); readers.len()];
    let mut batches = rows.execute_stream().await?;
    while let Some(batch) = batches.next().await {
        let batch = batch.context("comparing the new output with the old one")?;
        for ((converter, at), digest) in converters.iter().zip(&mut digests) {
            *digest = digest_with(*digest, &batch, converter, at)?;
        }
    }
    Ok(digests)
}

fn digest_with(
    before: Digest,
    batch: &RecordBatch,
    converter: &RowConverter,
    at: &[usize],
) -> Result<Digest> {
    let rows = before.rows + batch.num_rows() as u64;
    if at.is_empty() {
        return Ok(Digest { rows, ..before });
    }
    let columns: Vec<_> = at.iter().map(|at| batch.column(*at).clone()).collect();
    let converted = converter.convert_columns(&columns)?;
    let sum = converted.iter().fold(before.sum, |sum, row| {
        // Two hashes of 64 bits, so that no two tables have the same sum by chance.
        let half = |seed: u8| {
            let mut hasher = DefaultHasher::new();
            (seed, row.as_ref()).hash(&mut hasher);
            u128::from(hasher.finish())
        };
        sum.wrapping_add(half(0) << 64 | half(1))
    });
    Ok(Digest { rows, sum })
}
