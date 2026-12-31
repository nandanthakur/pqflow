//! JSON in a column of text, which DataFusion can't look into: the operators `->` and `->>` as
//! Postgres has them, and `json_items` and `is_json`.
//!
//! Only a session of pqflow has these functions. The workers of a cluster don't, so a model that
//! uses one runs here (`is_used`).
//!
//! Tests: `tests/it/json_text.rs`.

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::common::{exec_err, plan_err, DFSchema};
use datafusion::error::Result;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(crate) fn turn_on(ctx: &mut SessionContext) -> Result<()> {
    for kind in Kind::ALL {
        FunctionRegistry::register_udf(ctx, Arc::new(JsonFunction::new(kind).into()))?;
    }
    ctx.register_expr_planner(Arc::new(Arrows))
}

/// Whether `sql` needs one of these functions. SQL that can't be parsed fails elsewhere.
pub(crate) fn is_used(sql: &str) -> bool {
    struct Found(bool);
    impl Visitor for Found {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
            self.0 |= match expr {
                ast::Expr::BinaryOp { op, .. } => Kind::of(op).is_some(),
                ast::Expr::Function(function) => {
                    let name = function.name.to_string().to_lowercase();
                    Kind::ALL.iter().any(|kind| kind.name() == name)
                }
                _ => false,
            };
            ControlFlow::Continue(())
        }
    }
    let mut found = Found(false);
    if let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) {
        let _ = statements.visit(&mut found);
    }
    found.0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    /// `->`: the value at a key or a place in a list, as JSON.
    Get,
    /// `->>`: the same as text, so a string without its quotes.
    GetText,
    /// The items of a list, each as JSON.
    Items,
    IsJson,
}

impl Kind {
    const ALL: [Self; 4] = [Self::Get, Self::GetText, Self::Items, Self::IsJson];

    fn name(self) -> &'static str {
        match self {
            Self::Get => "json_get",
            Self::GetText => "json_get_text",
            Self::Items => "json_items",
            Self::IsJson => "is_json",
        }
    }

    fn of(op: &BinaryOperator) -> Option<Self> {
        match op {
            BinaryOperator::Arrow => Some(Self::Get),
            BinaryOperator::LongArrow => Some(Self::GetText),
            _ => None,
        }
    }
}

/// Gives the operators to the functions, where there is text on their left.
#[derive(Debug)]
struct Arrows;

impl ExprPlanner for Arrows {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let on_text = expr.left.get_type(schema).is_ok_and(|t| is_text(&t));
        match Kind::of(&expr.op).filter(|_| on_text) {
            Some(kind) => {
                let function = ScalarUDF::from(JsonFunction::new(kind));
                let call = function.call(vec![expr.left, expr.right]);
                Ok(PlannerResult::Planned(call))
            }
            None => Ok(PlannerResult::Original(expr)),
        }
    }
}

fn is_text(data_type: &DataType) -> bool {
    data_type.is_string() || data_type.is_null()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonFunction {
    kind: Kind,
    signature: Signature,
}

impl JsonFunction {
    fn new(kind: Kind) -> Self {
        let signature = Signature::user_defined(Volatility::Immutable);
        Self { kind, signature }
    }
}

impl ScalarUDFImpl for JsonFunction {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            Kind::Get | Kind::GetText => DataType::Utf8,
            Kind::Items => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            Kind::IsJson => DataType::Boolean,
        })
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let name = self.name();
        match (self.kind, types) {
            (Kind::Get | Kind::GetText, [json, key]) if is_text(json) => match key {
                key if is_text(key) => Ok(vec![DataType::Utf8, DataType::Utf8]),
                key if key.is_integer() => Ok(vec![DataType::Utf8, DataType::Int64]),
                key => plan_err!("{name} needs a key in quotes or a whole number, not {key}"),
            },
            (Kind::Get | Kind::GetText, _) => {
                plan_err!("{name} needs a text with JSON, and a key or the place in a list")
            }
            (_, [json]) if is_text(json) => Ok(vec![DataType::Utf8]),
            _ => plan_err!("{name} needs one text with JSON"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let is_one = (args.args.iter()).all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if is_one { 1 } else { args.number_rows };
        let args = ColumnarValue::values_to_arrays(&args.args)?;
        let json = args[0].as_string::<i32>();
        let result: ArrayRef = match self.kind {
            Kind::Get | Kind::GetText => {
                let as_text = self.kind == Kind::GetText;
                let key = Keys::of(&args[1]);
                let values = (0..rows).map(|row| match (value(json, row), key.at(row)) {
                    (Some(json), Some(key)) => get(json, key, as_text),
                    _ => Ok(None),
                });
                Arc::new(values.collect::<Result<StringArray>>()?)
            }
            Kind::Items => {
                let mut lists = ListBuilder::new(StringBuilder::new());
                for row in 0..rows {
                    let list = value(json, row).map(items).transpose()?.flatten();
                    lists.append_option(list.map(|list| list.into_iter().map(Some)));
                }
                Arc::new(lists.finish())
            }
            Kind::IsJson => {
                let parse = |text| serde_json::from_str::<&RawValue>(text).is_ok();
                let is_json = (0..rows).map(|row| value(json, row).map(parse));
                Arc::new(is_json.collect::<BooleanArray>())
            }
        };
        match is_one {
            true => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?)),
            false => Ok(ColumnarValue::Array(result)),
        }
    }
}

fn value(texts: &StringArray, row: usize) -> Option<&str> {
    texts.is_valid(row).then(|| texts.value(row))
}

enum Key<'a> {
    Name(&'a str),
    /// From 0, or from the end when it is negative.
    Place(i64),
}

enum Keys<'a> {
    Names(&'a StringArray),
    Places(&'a Int64Array),
}

impl<'a> Keys<'a> {
    /// `coerce_types` leaves no other type.
    fn of(array: &'a ArrayRef) -> Self {
        match array.data_type() {
            DataType::Int64 => Self::Places(array.as_primitive::<Int64Type>()),
            _ => Self::Names(array.as_string()),
        }
    }

    fn at(&self, row: usize) -> Option<Key<'a>> {
        match self {
            Self::Names(names) => value(names, row).map(Key::Name),
            Self::Places(places) => places.is_valid(row).then(|| Key::Place(places.value(row))),
        }
    }
}

/// What is at `key`; `None` when nothing is, or when `json` is of another kind.
fn get(json: &str, key: Key, as_text: bool) -> Result<Option<String>> {
    let found = match key {
        // Of a key that is there twice the last one counts, as in Postgres.
        Key::Name(name) => object(json)?.and_then(|mut fields| fields.remove(name)),
        Key::Place(place) => list(json)?.and_then(|items| {
            let place = match usize::try_from(place) {
                Ok(place) => Some(place),
                Err(_) => items.len().checked_sub(place.unsigned_abs() as usize),
            };
            items.get(place?).copied()
        }),
    };
    let Some(found) = found.map(RawValue::get) else {
        return Ok(None);
    };
    Ok(match found.as_bytes()[0] {
        b'n' if as_text => None,
        b'"' if as_text => Some(parse(found)?),
        _ => Some(found.to_string()),
    })
}

fn object(json: &str) -> Result<Option<HashMap<String, &RawValue>>> {
    match parse::<&RawValue>(json)?.get() {
        object if object.starts_with('{') => parse(object).map(Some),
        _ => Ok(None),
    }
}

fn list(json: &str) -> Result<Option<Vec<&RawValue>>> {
    match parse::<&RawValue>(json)?.get() {
        list if list.starts_with('[') => parse(list).map(Some),
        _ => Ok(None),
    }
}

fn items(json: &str) -> Result<Option<Vec<String>>> {
    let items = list(json)?;
    Ok(items.map(|items| items.iter().map(|item| item.get().to_string()).collect()))
}

/// Without the text in the error, as it may be somebody's data.
fn parse<'a, T: serde::Deserialize<'a>>(json: &'a str) -> Result<T> {
    serde_json::from_str(json).or_else(|e| {
        exec_err!("a text that JSON is taken from isn't JSON: {e}. is_json(text) finds such rows")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sql_that_needs_a_function_is_known() {
        for (sql, expected) in [
            ("SELECT a->'b' FROM t", true),
            ("SELECT 1 FROM t WHERE a->0->>'b' = 'x'", true),
            (
                "WITH x AS (SELECT UNNEST(JSON_ITEMS(a)) FROM t) SELECT * FROM x",
                true,
            ),
            ("SELECT is_json(a) FROM t", true),
            ("SELECT '->', a - 1 > 2 FROM t -- a->b", false),
            ("SELECT FROM WHERE", false),
        ] {
            assert_eq!(is_used(sql), expected, "{sql}");
        }
    }
}
