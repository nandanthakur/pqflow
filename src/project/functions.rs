//! The functions and operators of SQL that pqflow has on top of DataFusion's.
//!
//! Only a session of pqflow has them. The workers of a cluster don't, so a model that uses one
//! runs here (`used`).

use crate::project::config::{Functions, Keys};
use crate::project::{json_text, keyed_hash, pivot, similar_text};
use anyhow::bail;
use datafusion::error::Result;
use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{Expr, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(crate) fn turn_on(ctx: &mut SessionContext, keys: &Keys) -> Result<()> {
    let mut functions = json_text::functions();
    functions.extend(similar_text::functions());
    functions.push(keyed_hash::function(keys));
    for function in functions {
        FunctionRegistry::register_udf(ctx, Arc::new(function))?;
    }
    pivot::turn_on(ctx)?;
    ctx.register_expr_planner(Arc::new(json_text::Arrows))
}

/// Fails for a function of the project that has the name of one that is there already: in the SQL
/// of the project nobody could see which one it is.
pub(crate) fn refuse_known(functions: &Functions) -> anyhow::Result<()> {
    if functions.names().next().is_none() {
        return Ok(());
    }
    let mut ctx = SessionContext::new();
    turn_on(&mut ctx, &Keys::default())?;
    let state = ctx.state();
    let is_known = |name: &&str| {
        state.scalar_functions().contains_key(*name)
            || state.aggregate_functions().contains_key(*name)
            || state.window_functions().contains_key(*name)
    };
    if let Some(name) = functions.names().find(is_known) {
        bail!("[functions] {name}: SQL has a function with this name already; use another name");
    }
    Ok(())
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
                        keyed_hash::NAME => name,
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
            ("SELECT hmac(a, 'k') FROM t", Some("hmac")),
            ("SELECT '->', a - 1 > 2 FROM t -- a->b", None),
            ("SELECT FROM WHERE", None),
        ] {
            assert_eq!(used(sql).as_deref(), expected, "{sql}");
        }
    }
}
