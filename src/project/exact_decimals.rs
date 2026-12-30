//! `exact_decimals = true`: a number with a point that is calculated with a `DECIMAL` is one too,
//! as a whole number is anyway. DataFusion reads `1.19` as a `DOUBLE`, and a `DECIMAL` times that
//! is a `DOUBLE`, which can't hold most amounts exactly: 2.50 * 1.19 is 2.9749999999999996.
//!
//! DataFusion's own setting, `parse_float_as_decimal`, makes every such number a `DECIMAL`, also
//! beside a `DOUBLE`. Then `v > 1.5` fails when a `v` is NaN or above 10^15, `coalesce(v, 0.0)`
//! is a `DECIMAL`, and `1.0 * 2 / 3` is 0.66666. So this changes only a calculation that has a
//! `DECIMAL` on one side.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::{BinaryExpr, Case};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{Expr, ExprSchemable, Operator};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use std::sync::Arc;

/// The most digits of a `DECIMAL` in 128 bits.
const MAX_DIGITS: usize = 38;

pub(crate) fn turn_on(ctx: &mut SessionContext) -> Result<()> {
    ctx.register_expr_planner(Arc::new(ExactDecimals))
}

#[derive(Debug)]
struct ExactDecimals;

impl ExprPlanner for ExactDecimals {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        use BinaryOperator::{Divide, Minus, Modulo, Multiply, Plus};
        let RawBinaryExpr { op, left, right } = expr;
        let (mut left, mut right) = (left, right);
        if matches!(op, Plus | Minus | Multiply | Divide | Modulo) {
            // One without a type, such as a variable, is for DataFusion to judge.
            let types = (left.get_type(schema), right.get_type(schema));
            match types {
                (Ok(l), Ok(DataType::Float64)) if l.is_decimal() => {
                    right = exact(&right, schema).unwrap_or(right);
                }
                (Ok(DataType::Float64), Ok(r)) if r.is_decimal() => {
                    left = exact(&left, schema).unwrap_or(left);
                }
                _ => {}
            }
        }
        Ok(PlannerResult::Original(RawBinaryExpr { op, left, right }))
    }
}

/// `expr` without a `DOUBLE` in it, if only numbers written in the SQL made it one. A division
/// among them stays: as a `DECIMAL`, 1 / 3.0 is 0.3333.
fn exact(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    let of = |expr: &Expr| exact(expr, schema);
    match expr {
        Expr::Literal(value, metadata) => {
            Some(Expr::Literal(exact_number(value)?, metadata.clone()))
        }
        Expr::Negative(inner) => Some(Expr::Negative(Box::new(of(inner)?))),
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply) =>
        {
            let (left, right) = (Box::new(of(left)?), Box::new(of(right)?));
            Some(Expr::BinaryExpr(BinaryExpr::new(left, *op, right)))
        }
        Expr::Case(case) => {
            let then = case.when_then_expr.iter();
            let then: Option<_> = then
                .map(|(when, then)| Some((when.clone(), Box::new(of(then)?))))
                .collect();
            let other = match &case.else_expr {
                Some(other) => Some(Box::new(of(other)?)),
                None => None,
            };
            Some(Expr::Case(Case::new(case.expr.clone(), then?, other)))
        }
        _ => {
            let data_type = expr.get_type(schema).ok()?;
            (data_type.is_integer() || data_type.is_decimal()).then(|| expr.clone())
        }
    }
}

/// The number as it is written, with no more digits than it needs. `None` for one with too many,
/// such as 1e300, and for what isn't a number.
fn exact_number(value: &ScalarValue) -> Option<ScalarValue> {
    let text = match value {
        ScalarValue::Null => return Some(ScalarValue::Null),
        // The shortest text that gives this DOUBLE, which is the one in the SQL.
        ScalarValue::Float64(Some(number)) if number.is_finite() => number.to_string(),
        ScalarValue::Int64(Some(number)) => number.to_string(),
        _ => return None,
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let digits = format!("{whole}{fraction}").parse::<i128>().ok()?;
    let needed = digits.unsigned_abs().to_string().len().max(fraction.len());
    (needed <= MAX_DIGITS)
        .then(|| ScalarValue::Decimal128(Some(digits), needed as u8, fraction.len() as i8))
}
