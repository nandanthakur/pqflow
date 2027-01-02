//! The rows that an append or a merge finds in its SELECT but leaves out, as it can't tell whether
//! they are new: those without an `updated_at`, and for an append those with the same one as the
//! newest row of the output. It adds the latter when it finds out which they are (`missing`).
//!
//! They are counted while the run reads its new rows, so the SELECT runs once. For that its
//! filter lets them through, and the next step counts and drops them. A source that can't look
//! for them would send everything instead of the new rows, such as a web API with `incremental`
//! for rows without a value: there they aren't counted. Neither are those of the newest file when
//! `updated_at` is a file's name, as that file would be read again in each run.
//!
//! Such a row may be in the output or in quarantine already. An append has no key to find it by,
//! so as many as are there don't count.

use crate::inputs::file_names::Named;
use crate::outputs::executed_plans::Plans;
use crate::outputs::output::Output;
use crate::outputs::quarantine::Aside;
use crate::outputs::row_cache::cache_rows;
use crate::util::column_types::portable_types;
use crate::util::sql::{newer_than, quote_ident};
use anyhow::{Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::catalog::default_table_source::source_as_provider;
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
    /// What rows are read by, once they are.
    read_by: Option<ReadBy>,
    counts: Arc<Counts>,
}

struct ReadBy {
    updated_at: String,
    /// Where the run starts to read.
    start: ScalarValue,
}

#[derive(Debug, Default)]
struct Counts {
    without_value: AtomicU64,
    at_start: AtomicU64,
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
        let is_new = newer_than(updated_at, start.clone(), inclusive);
        let newer = df.clone().filter(is_new.clone())?;
        let schema = df.schema();
        if schema.has_column_with_unqualified_name(IS_NEW) {
            return Ok(newer);
        }
        let column = schema.field_with_unqualified_name(updated_at)?;
        let is_null = (column.is_nullable()).then(|| ident(updated_at).is_null());
        let is_start =
            (!inclusive && !start.is_null()).then(|| ident(updated_at).eq(lit(start.clone())));
        let fewest = Reads::of(&newer)?;
        for (is_null, is_start) in [
            (is_null.clone(), is_start.clone()),
            (None, is_start),
            (is_null, None),
        ] {
            let more = is_null.iter().chain(&is_start).cloned();
            let Some(more) = more.reduce(Expr::or) else {
                continue;
            };
            let read = df.clone().filter(is_new.clone().or(more))?;
            if !Reads::of(&read)?.is_like(&fewest) {
                continue;
            }
            self.read_by = Some(ReadBy {
                updated_at: updated_at.to_string(),
                start,
            });
            let none = || lit(false);
            let flags = vec![
                is_new,
                is_null.unwrap_or_else(none),
                is_start.unwrap_or_else(none),
            ];
            let columns = newer.schema().columns().into_iter().map(Expr::from);
            let count = ScalarUDF::from(Count::new(self.counts.clone()));
            // A column first: DataFusion moves a condition below a GROUP BY, where it would count
            // other rows, but not one on a column whose value may change.
            let counted = read.with_column(IS_NEW, count.call(flags))?;
            let counted = counted.filter(ident(IS_NEW))?;
            return Ok(counted.select(columns.collect::<Vec<_>>())?);
        }
        Ok(newer)
    }

    /// For an append whose new rows are staged: those rows of `df`, the whole SELECT, that have the
    /// time of the newest row, but are neither in the output nor in quarantine. A row that is
    /// there twice has to be twice in them.
    ///
    /// `None` if there are none, or if more rows than are missing look like no other: then a row
    /// was changed in place, or each has a value that a run makes, such as `now()`, and adding
    /// them would give a row twice.
    pub(super) async fn missing(
        &self,
        ctx: &SessionContext,
        output: &Output<'_>,
        aside: &Aside<'_>,
        df: DataFrame,
    ) -> Result<Option<DataFrame>> {
        let found = self.counts.at_start.load(Ordering::Relaxed);
        let (Some(ReadBy { updated_at, start }), true) = (&self.read_by, found > 0) else {
            return Ok(None);
        };
        let there = rows_at(ctx, output, aside, updated_at, start).await?;
        let missing = found.saturating_sub(count_rows(&there).await?);
        let df = portable_types(df.filter(ident(updated_at).eq(lit(start.clone())))?)?;
        let fields = df.schema().fields().iter();
        let fields = fields.map(|field| SortField::new(field.data_type().clone()));
        if missing == 0 || !RowConverter::supports_fields(&fields.collect::<Vec<_>>()) {
            return Ok(None);
        }
        let rows = without_all(df, there)?.limit(0, Some(missing as usize + 1))?;
        let rows = cache_rows(rows, &Plans::default()).await?;
        let is_clear = rows.clone().count().await? as u64 == missing;
        Ok(is_clear.then_some(rows))
    }

    /// The rows that were left out, once the output is in place.
    pub(super) async fn finish(
        &self,
        ctx: &SessionContext,
        output: &Output<'_>,
        aside: &Aside<'_>,
    ) -> Result<Option<Found>> {
        let Some(ReadBy { updated_at, start }) = &self.read_by else {
            return Ok(None);
        };
        let name = &output.model.name;
        let mut rows = 0;
        let mut warnings = Vec::new();
        let null = ScalarValue::Null;
        for (count, value) in [
            (&self.counts.without_value, &null),
            (&self.counts.at_start, start),
        ] {
            let found = count.load(Ordering::Relaxed);
            if found == 0 {
                continue;
            }
            let kept = async {
                let rows = rows_at(ctx, output, aside, updated_at, value).await?;
                count_rows(&rows).await
            };
            let kept = kept
                .await
                .with_context(|| format!("counting the rows that model '{name}' left out"))?;
            let left_out = found.saturating_sub(kept);
            if left_out > 0 {
                rows += left_out;
                warnings.push(warning(name, updated_at, left_out, value.is_null()));
            }
        }
        Ok((rows > 0).then(|| Found {
            rows,
            warning: warnings.join("; "),
        }))
    }
}

fn warning(model: &str, updated_at: &str, rows: u64, is_null: bool) -> String {
    let what = if rows == 1 { "row" } else { "rows" };
    let why = match is_null {
        true => format!(
            "without a value in {updated_at}, as it only reads newer rows; give each row one in \
             the model's SQL, such as coalesce({updated_at}, <another column>)"
        ),
        false => format!(
            "with the same {updated_at} as its newest row, as it only reads newer rows; with a \
             unique_key it would read that {updated_at} again"
        ),
    };
    format!("model '{model}' left out {rows} {what} {why}")
}

async fn count_rows(places: &[DataFrame]) -> Result<u64> {
    let mut count = 0;
    for rows in places {
        count += rows.clone().count().await? as u64;
    }
    Ok(count)
}

/// Which of several equal rows one is; never written.
const COPY: &str = "__pqflow_copy";

/// The rows of `df` that aren't in `places`, as `EXCEPT ALL` has them: of a row that is there
/// twice and in `places` once, one is left. DataFusion's own `EXCEPT ALL` would leave none.
fn without_all(df: DataFrame, places: Vec<DataFrame>) -> Result<DataFrame> {
    let schema = df.schema().clone();
    let same = |rows: DataFrame| -> Result<DataFrame> {
        let columns = schema.fields().iter().map(|field| {
            let has = rows.schema().has_column_with_unqualified_name(field.name());
            let value = if has {
                ident(field.name())
            } else {
                lit(ScalarValue::Null)
            };
            cast(value, field.data_type().clone()).alias(field.name())
        });
        Ok(rows.clone().select(columns.collect::<Vec<_>>())?)
    };
    let names: Vec<String> = (schema.fields().iter().map(|f| quote_ident(f.name()))).collect();
    let number = format!("ROW_NUMBER() OVER (PARTITION BY {})", names.join(", "));
    let numbered = |rows: DataFrame| -> Result<DataFrame> {
        let copy = rows.parse_sql_expr(&number)?;
        Ok(rows.with_column(COPY, copy)?)
    };
    let mut there: Option<DataFrame> = None;
    for rows in places {
        let rows = same(rows)?;
        there = Some(match there {
            Some(there) => there.union(rows)?,
            None => rows,
        });
    }
    let Some(there) = there else {
        return Ok(df);
    };
    let left = numbered(same(df)?)?.except(numbered(there)?)?;
    Ok(left.drop_columns(&[COPY])?)
}

/// The rows with `value` in `updated_at`, of the output and of the quarantine.
async fn rows_at(
    ctx: &SessionContext,
    output: &Output<'_>,
    aside: &Aside<'_>,
    updated_at: &str,
    value: &ScalarValue,
) -> Result<Vec<DataFrame>> {
    let mut found = Vec::new();
    let places = [Some(output.read(ctx).await?), aside.saved_rows().await?];
    for rows in places.into_iter().flatten() {
        // One in quarantine may be from before the model had the column, or had it in this type.
        let field = rows.schema().field_with_unqualified_name(updated_at);
        let value = field.and_then(|field| value.cast_to(field.data_type()));
        let is_it = match value {
            Ok(value) if value.is_null() => ident(updated_at).is_null(),
            Ok(value) => ident(updated_at).eq(lit(value)),
            Err(_) => continue,
        };
        found.push(rows.filter(is_it)?);
    }
    Ok(found)
}

/// What a query gets from its sources.
#[derive(Default)]
struct Reads {
    /// How many conditions they get.
    filters: usize,
    /// How many tables are read. A folder whose files differ is one for each file that can match.
    tables: usize,
    /// The conditions that say which files are read, by their name.
    by_name: Vec<String>,
}

impl Reads {
    fn of(df: &DataFrame) -> Result<Self> {
        let mut reads = Self::default();
        let plan = df.clone().into_optimized_plan()?;
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                reads.tables += 1;
                reads.filters += scan.filters.len();
                let table = source_as_provider(&scan.source)?;
                if let Some(files) = table.downcast_ref::<Named>() {
                    let name = files.column().name();
                    let on_name =
                        |filter: &&Expr| filter.column_refs().iter().any(|c| c.name() == name);
                    let on_name = scan.filters.iter().filter(on_name);
                    reads.by_name.extend(on_name.map(Expr::to_string));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(reads)
    }

    /// Whether no source sends much more than for `other`: the rows of a time, but not a whole
    /// file of that name again, nor everything.
    fn is_like(&self, other: &Self) -> bool {
        self.filters >= other.filters
            && self.tables <= other.tables
            && self.by_name == other.by_name
    }
}

/// `count(is_new, is_null, is_start)`: whether a row is new, counting the others.
#[derive(Debug)]
struct Count {
    signature: Signature,
    counts: Arc<Counts>,
}

impl Count {
    fn new(counts: Arc<Counts>) -> Self {
        // Volatile, so that DataFusion calls it once for each row that gets here.
        let signature = Signature::exact(vec![DataType::Boolean; 3], Volatility::Volatile);
        Self { signature, counts }
    }
}

impl PartialEq for Count {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.counts, &other.counts)
    }
}

impl Eq for Count {}

impl Hash for Count {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.counts).hash(state);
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
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        for (flag, count) in [
            (&args[1], &self.counts.without_value),
            (&args[2], &self.counts.at_start),
        ] {
            let rows = flag.to_array(number_rows)?.as_boolean().true_count();
            count.fetch_add(rows as u64, Ordering::Relaxed);
        }
        Ok(args[0].clone())
    }
}
