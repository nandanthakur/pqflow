//! `each = { ..., keep = true }` of a web API: a value that the output of a model has already is
//! not asked for again.
//!
//! A source has no memory, so the output of the model is what says which values it has, as it
//! says the newest time for `incremental`. A run that adds to the output filters the SELECT with
//! `not_kept`, and DataFusion hands that filter to the source, which leaves out those requests.
//! The filter is checked on the rows too: a SELECT that doesn't let it through to the source
//! costs requests, and never a row.
//!
//! One that builds a model whole has no such filter, so it has every row.

use crate::project::config::Sources;
use crate::project::dag::{Dag, Model};
use crate::project::settings::Materialization;
use anyhow::{bail, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::Expr;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

impl Dag {
    /// Set `keeps` of the models that read a source with `keep`. Fails for a model that could
    /// lose rows by it, as it writes some of its output again from what the SELECT has now.
    pub(crate) fn with_kept_values(self, sources: &Sources) -> Result<Self> {
        let columns = |source: &str| {
            let source = &sources.get(source)?.connector()?.source;
            let columns = [Some(source.keeps()?), source.keeps_until()];
            Some(columns.into_iter().flatten().map(str::to_string).collect())
        };
        self.map_models(|model| {
            let mut kept = model
                .sources
                .iter()
                .filter_map(|source| Some((source.clone(), columns(source)?)));
            let Some((source, columns)) = kept.next() else {
                return Ok(model);
            };
            let name = &model.name;
            if let Some((other, _)) = kept.next() {
                bail!("model '{name}' reads '{source}' and '{other}', and both keep their values; read one in each model");
            }
            drop(kept);
            if let Some(why) = refused(&model) {
                bail!(
                    "model '{name}' reads source '{source}', whose each has keep = true. That is \
                     for an incremental model that only adds rows, and this one {why}"
                );
            }
            Ok(Model {
                keeps: columns,
                ..model
            })
        })
    }
}

fn refused(model: &Model) -> Option<&'static str> {
    if !matches!(model.materialization, Materialization::Incremental { .. }) {
        return Some("isn't incremental");
    }
    if model.lookback_days.is_some() {
        return Some("has lookback");
    }
    if model.refresh.is_some() {
        return Some("has refresh");
    }
    model.deletes.missing.then_some("has delete_missing")
}

/// The texts of what a row has in the columns that say whether it is kept.
pub(crate) type Kept = Vec<Option<String>>;

/// Whether a row has none of `values` in `columns`. One with a NULL in the first is none of them.
pub(crate) fn not_kept(columns: Vec<Expr>, values: HashSet<Kept>) -> Expr {
    let function = NotKept {
        signature: Signature::any(columns.len(), Volatility::Immutable),
        values: Arc::new(values),
    };
    ScalarUDF::new_from_impl(function).call(columns)
}

/// For a `filter` that is `not_kept` of `columns`, or of casts of them: says of a value of each
/// whether the filter leaves out their rows.
pub(crate) fn leaves_out(
    filter: &Expr,
    columns: &[&str],
) -> Option<impl Fn(&Vec<ScalarValue>) -> bool> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = filter else {
        return None;
    };
    let values = Arc::clone(&func.inner().downcast_ref::<NotKept>()?.values);
    if args.len() != columns.len() {
        return None;
    }
    let casts = args.iter().zip(columns).map(|(arg, column)| {
        let (read, to) = match arg {
            Expr::Column(read) => (read, None),
            Expr::Cast(cast) => match cast.expr.as_ref() {
                Expr::Column(read) => (read, Some(cast.field.data_type().clone())),
                _ => return None,
            },
            _ => return None,
        };
        (read.name == *column).then_some(to)
    });
    let casts: Vec<Option<DataType>> = casts.collect::<Option<_>>()?;
    Some(move |row: &Vec<ScalarValue>| {
        // As the filter sees it.
        let text = |(value, to): (&ScalarValue, &Option<DataType>)| {
            let value = match to {
                Some(to) => value.cast_to(to)?,
                None => value.clone(),
            };
            match value.cast_to(&DataType::Utf8)? {
                ScalarValue::Utf8(text) => DfResult::Ok(text),
                _ => Ok(None),
            }
        };
        let texts: DfResult<Kept> = row.iter().zip(&casts).map(text).collect();
        // One that can't be read is asked for.
        texts.is_ok_and(|texts| values.contains(&texts))
    })
}

/// The rows of `columns` as `not_kept` takes them, without those with a NULL in the first.
pub(crate) fn kept(columns: &[ArrayRef]) -> DfResult<impl Iterator<Item = Kept>> {
    let rows = texts(columns)?;
    Ok(rows.into_iter().filter(|row| row[0].is_some()))
}

fn texts(columns: &[ArrayRef]) -> DfResult<Vec<Kept>> {
    let columns = columns.iter().map(|column| cast(column, &DataType::Utf8));
    let columns = columns.collect::<Result<Vec<_>, _>>()?;
    let columns: Vec<_> = columns.iter().map(|c| c.as_string::<i32>()).collect();
    let rows = 0..columns.first().map_or(0, |column| column.len());
    let text = |row: usize| {
        let values = columns.iter();
        values.map(move |column| column.is_valid(row).then(|| column.value(row).to_string()))
    };
    Ok(rows.map(|row| text(row).collect()).collect())
}

#[derive(Debug)]
struct NotKept {
    signature: Signature,
    values: Arc<HashSet<Kept>>,
}

impl PartialEq for NotKept {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.values, &other.values)
    }
}

impl Eq for NotKept {}

impl Hash for NotKept {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.values).hash(state);
    }
}

impl ScalarUDFImpl for NotKept {
    fn name(&self) -> &str {
        "not_kept"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let columns = args.args.iter().map(|value| value.to_array(rows));
        let rows = texts(&columns.collect::<DfResult<Vec<_>>>()?)?;
        let is_new = rows.iter().map(|row| Some(!self.values.contains(row)));
        let is_new: BooleanArray = is_new.collect();
        Ok(ColumnarValue::Array(Arc::new(is_new)))
    }
}
