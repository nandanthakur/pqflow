//! The rows that an append or a merge finds in its SELECT but doesn't read, as it can't tell
//! whether they are new: those without an `updated_at`.
//!
//! They are counted while the run reads its new rows, so the SELECT runs once. For that its
//! filter lets them through, and the next step counts and drops them. A source that can't look
//! for them would send everything instead of the new rows, such as a web API with `incremental`:
//! there nothing is counted.
//!
//! Such a row may be in the output or in quarantine since a build of the whole SELECT. So as many
//! as are there don't count.

use crate::outputs::output::Output;
use crate::outputs::quarantine::Aside;
use crate::project::dag::Model;
use crate::util::sql::newer_than;
use anyhow::{Context, Result};
use datafusion::arrow::array::{AsArray, BooleanArray};
use datafusion::arrow::compute::and_not;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::*;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A column that is there between the two steps, and never written.
const IS_NEW: &str = "__pqflow_is_new";

/// What a run leaves out, for a model's warning.
#[derive(Default)]
pub(super) struct LeftOut {
    /// The name of `updated_at`, once rows are read by it.
    updated_at: Option<String>,
    without_value: Arc<AtomicU64>,
}

/// Rows that were left out: at least one.
pub(super) struct Found {
    pub(super) rows: u64,
    pub(super) warning: String,
}

impl LeftOut {
    /// The rows of `df` from `start` on, as `newer_than` has them.
    pub(super) fn newer(
        &mut self,
        df: DataFrame,
        updated_at: &str,
        start: ScalarValue,
        inclusive: bool,
    ) -> Result<DataFrame> {
        let is_new = newer_than(updated_at, start, inclusive);
        let newer = df.clone().filter(is_new.clone())?;
        let schema = df.schema();
        let can_be_null = schema
            .field_with_unqualified_name(updated_at)?
            .is_nullable();
        if !can_be_null || schema.has_column_with_unqualified_name(IS_NEW) {
            return Ok(newer);
        }
        let is_null = ident(updated_at).is_null();
        let both = df.filter(is_new.clone().or(is_null.clone()))?;
        if source_filters(&both)? < source_filters(&newer)? {
            return Ok(newer);
        }
        self.updated_at = Some(updated_at.to_string());
        let columns: Vec<Expr> = newer
            .schema()
            .columns()
            .into_iter()
            .map(Expr::from)
            .collect();
        let count = ScalarUDF::from(Count::new(self.without_value.clone()));
        // A column first: DataFusion moves a condition below a GROUP BY, where it would count
        // other rows, but not one on a column whose value may change.
        let counted = both.with_column(IS_NEW, count.call(vec![is_new, is_null]))?;
        Ok(counted.filter(ident(IS_NEW))?.select(columns)?)
    }

    /// The rows that were left out, once the output is in place.
    pub(super) async fn finish(
        &self,
        ctx: &SessionContext,
        output: &Output<'_>,
        aside: &Aside<'_>,
    ) -> Result<Option<Found>> {
        let model = output.model;
        let found = self.without_value.load(Ordering::Relaxed);
        let (Some(updated_at), 1..) = (&self.updated_at, found) else {
            return Ok(None);
        };
        let kept = kept(ctx, output, aside, updated_at).await;
        let kept = kept
            .with_context(|| format!("counting the rows that model '{}' left out", model.name))?;
        let rows = found.saturating_sub(kept);
        Ok((rows > 0).then(|| Found {
            rows,
            warning: warning(model, updated_at, rows),
        }))
    }
}

fn warning(model: &Model, updated_at: &str, rows: u64) -> String {
    let what = if rows == 1 { "row" } else { "rows" };
    format!(
        "model '{}' left out {rows} {what} without a value in {updated_at}, as it only reads newer \
         rows; give each row one in the model's SQL, such as coalesce({updated_at}, \
         <another column>)",
        model.name
    )
}

/// How many rows without a value in `updated_at` are in the output and in quarantine.
async fn kept(
    ctx: &SessionContext,
    output: &Output<'_>,
    aside: &Aside<'_>,
    updated_at: &str,
) -> Result<u64> {
    let mut kept = 0;
    let places = [Some(output.read(ctx).await?), aside.saved_rows().await?];
    for rows in places.into_iter().flatten() {
        // One in quarantine may be from before the model had the column.
        if rows.schema().has_column_with_unqualified_name(updated_at) {
            kept += rows.filter(ident(updated_at).is_null())?.count().await? as u64;
        }
    }
    Ok(kept)
}

/// How many conditions of `df` its sources get.
fn source_filters(df: &DataFrame) -> Result<usize> {
    let mut filters = 0;
    df.clone()
        .into_optimized_plan()?
        .apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                filters += scan.filters.len();
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    Ok(filters)
}

/// `count(is_new, is_null)`: whether a row is new, counting those that are null.
#[derive(Debug)]
struct Count {
    signature: Signature,
    nulls: Arc<AtomicU64>,
}

impl Count {
    fn new(nulls: Arc<AtomicU64>) -> Self {
        // Volatile, so that DataFusion calls it once for each row that gets here.
        let signature = Signature::exact(vec![DataType::Boolean; 2], Volatility::Volatile);
        Self { signature, nulls }
    }
}

impl PartialEq for Count {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.nulls, &other.nulls)
    }
}

impl Eq for Count {}

impl Hash for Count {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.nulls).hash(state);
    }
}

impl ScalarUDFImpl for Count {
    fn name(&self) -> &str {
        "count_left_out"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let flag = |i: usize| -> DfResult<BooleanArray> {
            Ok(args.args[i].to_array(rows)?.as_boolean().clone())
        };
        let (is_new, is_null) = (flag(0)?, flag(1)?);
        let nulls = is_null.true_count() as u64;
        self.nulls.fetch_add(nulls, Ordering::Relaxed);
        Ok(ColumnarValue::Array(Arc::new(and_not(&is_new, &is_null)?)))
    }
}
