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
use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray};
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
        let column = |source: &str| sources.get(source)?.connector()?.source.keeps();
        self.map_models(|model| {
            let mut kept = model
                .sources
                .iter()
                .filter_map(|source| Some((source.clone(), column(source)?.to_string())));
            let Some((source, column)) = kept.next() else {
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
                keeps: Some(column),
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

/// Whether the value of `column` is none of `values`, each as its text. NULL is none.
pub(crate) fn not_kept(column: Expr, values: HashSet<String>) -> Expr {
    let function = NotKept {
        signature: Signature::any(1, Volatility::Immutable),
        values: Arc::new(values),
    };
    ScalarUDF::new_from_impl(function).call(vec![column])
}

/// For a `filter` that is `not_kept` of `column`, or of a cast of it: says of a value of the
/// column whether the filter leaves out its rows.
pub(crate) fn leaves_out(filter: &Expr, column: &str) -> Option<impl Fn(&ScalarValue) -> bool> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = filter else {
        return None;
    };
    let values = Arc::clone(&func.inner().downcast_ref::<NotKept>()?.values);
    let [value] = args.as_slice() else {
        return None;
    };
    let (read, to) = match value {
        Expr::Column(read) => (read, None),
        Expr::Cast(cast) => match cast.expr.as_ref() {
            Expr::Column(read) => (read, Some(cast.field.data_type().clone())),
            _ => return None,
        },
        _ => return None,
    };
    (read.name == column).then_some(move |value: &ScalarValue| {
        let value = match &to {
            Some(to) => value.cast_to(to),
            None => Ok(value.clone()),
        };
        // As the filter sees it. One that can't be read is asked for.
        let text = value.and_then(|value| value.cast_to(&DataType::Utf8));
        matches!(text, Ok(ScalarValue::Utf8(Some(text))) if values.contains(&text))
    })
}

/// The texts of `values`, as `not_kept` takes them.
pub(crate) fn texts(values: &ArrayRef) -> DfResult<impl Iterator<Item = String>> {
    let texts = cast(values, &DataType::Utf8)?;
    let texts: Vec<String> = texts
        .as_string::<i32>()
        .iter()
        .flatten()
        .map(str::to_string)
        .collect();
    Ok(texts.into_iter())
}

#[derive(Debug)]
struct NotKept {
    signature: Signature,
    values: Arc<HashSet<String>>,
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
        let values = args.args[0].to_array(args.number_rows)?;
        let texts = cast(&values, &DataType::Utf8)?;
        let is_new = |text: Option<&str>| Some(text.is_none_or(|text| !self.values.contains(text)));
        let is_new: BooleanArray = texts.as_string::<i32>().iter().map(is_new).collect();
        Ok(ColumnarValue::Array(Arc::new(is_new)))
    }
}
