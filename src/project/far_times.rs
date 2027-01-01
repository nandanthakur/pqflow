//! `TIMESTAMP '9999-12-31'`, the usual end of a row that is still valid. DataFusion reads a time
//! in the SQL with nanoseconds, which end in the year 2262, and fails for a later one. Such a
//! literal is read with microseconds here. One that DataFusion can read keeps its type.

use crate::util::errors::causes;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    CastKind, DataType as SqlType, Expr, TypedString, ValueWithSpan, VisitMut, VisitorMut,
};
use std::ops::ControlFlow;

/// Plans SQL of the project, as `SessionContext::sql` does, but for such literals.
pub(crate) async fn plan(ctx: &SessionContext, sql: &str) -> Result<DataFrame> {
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let mut statement = state.sql_to_statement(sql, &dialect)?;
    widen(&mut statement);
    let plan = state.statement_to_plan(statement).await?;
    ctx.execute_logical_plan(plan).await
}

/// `e` with what to do about it, when such a time met a column with nanoseconds.
pub(crate) fn explained(e: anyhow::Error, model: &str) -> anyhow::Error {
    let is_too_late = causes(&e).iter().any(|cause| {
        let text = cause.to_string();
        text.contains("to Timestamp(ns)") && text.contains("exceeds the representable")
    });
    match is_too_late {
        true => e.context(format!(
            "model '{model}' has a time outside the years 1678 to 2261 beside one with \
             nanoseconds, which can't hold it; write CAST(... AS TIMESTAMP(6)) around the other"
        )),
        false => e,
    }
}

fn widen(statement: &mut Statement) {
    match statement {
        Statement::Statement(statement) => {
            let _ = statement.visit(&mut Widen);
        }
        Statement::Explain(explain) => widen(&mut explain.statement),
        _ => {}
    }
}

struct Widen;

impl VisitorMut for Widen {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::TypedString(TypedString {
                data_type, value, ..
            }) => widen_type(data_type, value),
            // `TRY_CAST` gives NULL for such a time.
            Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type,
                ..
            } => {
                if let Expr::Value(value) = expr.as_ref() {
                    widen_type(data_type, value);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn widen_type(data_type: &mut SqlType, value: &ValueWithSpan) {
    let (SqlType::Timestamp(precision @ None, _), Some(text)) =
        (data_type, value.clone().into_string())
    else {
        return;
    };
    let text = ScalarValue::Utf8(Some(text));
    let fits = |unit| text.cast_to(&DataType::Timestamp(unit, None)).is_ok();
    if !fits(TimeUnit::Nanosecond) && fits(TimeUnit::Microsecond) {
        *precision = Some(6);
    }
}
