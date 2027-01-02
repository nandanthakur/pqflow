//! The functions and operators of SQL that pqflow has on top of DataFusion's.
//!
//! Only a session of pqflow has them. The workers of a cluster don't, so a model that uses one
//! runs here (`used`).

use crate::project::{json_text, similar_text};
use datafusion::error::Result;
use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{Expr, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(crate) fn turn_on(ctx: &mut SessionContext) -> Result<()> {
    for function in json_text::functions()
        .into_iter()
        .chain(similar_text::functions())
    {
        FunctionRegistry::register_udf(ctx, Arc::new(function))?;
    }
    ctx.register_expr_planner(Arc::new(json_text::Arrows))
}

/// The first of them that `sql` needs. SQL that can't be parsed fails elsewhere.
pub(crate) fn used(sql: &str) -> Option<String> {
    struct Found;
    impl Visitor for Found {
        type Break = String;

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<String> {
            let found = match expr {
                Expr::BinaryOp { op, .. } if json_text::is_operator(op) => JSON.to_string(),
                Expr::Function(function) => {
                    let name = function.name.to_string().to_lowercase();
                    match name.as_str() {
                        name if json_text::NAMES.contains(&name) => JSON.to_string(),
                        name if similar_text::NAMES.contains(&name) => name.to_string(),
                        _ => return ControlFlow::Continue(()),
                    }
                }
                _ => return ControlFlow::Continue(()),
            };
            ControlFlow::Break(found)
        }
    }
    let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    statements.visit(&mut Found).break_value()
}

const JSON: &str = "the JSON text";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sql_that_needs_a_function_is_known() {
        for (sql, expected) in [
            ("SELECT a->'b' FROM t", Some(JSON)),
            ("SELECT 1 FROM t WHERE a->0->>'b' = 'x'", Some(JSON)),
            (
                "WITH x AS (SELECT UNNEST(JSON_ITEMS(a)) FROM t) SELECT * FROM x",
                Some(JSON),
            ),
            ("SELECT is_json(a) FROM t", Some(JSON)),
            ("SELECT lower(Unaccent(a)) FROM t", Some("unaccent")),
            ("SELECT '->', a - 1 > 2 FROM t -- a->b", None),
            ("SELECT FROM WHERE", None),
        ] {
            assert_eq!(used(sql).as_deref(), expected, "{sql}");
        }
    }
}
