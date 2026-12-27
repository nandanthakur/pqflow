//! Quoted names, literals and filters for the SQL and expressions pqflow builds,
//! and the `$key` placeholders in the SQL it reads.

use anyhow::{bail, Result};
use datafusion::common::ScalarValue;
use datafusion::prelude::{ident, lit, Expr};
use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Value as SqlValue, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::BTreeSet;
use std::ops::ControlFlow;

/// A name in SQL, whatever characters it has: `"order ""x"""`.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A text in SQL, for servers where a backslash is a plain character: `'it''s'`.
pub fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Whether `text` names a table without quotes, with or without one schema.
pub fn is_table_name(text: &str) -> bool {
    let identifier = |part: &str| {
        part.chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    let mut parts = text.split('.');
    let (first, second, rest) = (parts.next(), parts.next(), parts.next());
    rest.is_none() && first.is_some_and(identifier) && second.is_none_or(identifier)
}

/// The rows of `column` past `watermark`, the largest value in the output
/// (`inclusive` keeps the rows at it). A NULL watermark means the output has
/// no timestamps yet, so any non-NULL one is new.
pub(crate) fn newer_than(column: &str, watermark: ScalarValue, inclusive: bool) -> Expr {
    let column = ident(column);
    match (watermark.is_null(), inclusive) {
        (true, _) => column.is_not_null(),
        (false, true) => column.gt_eq(lit(watermark)),
        (false, false) => column.gt(lit(watermark)),
    }
}

/// Letters, digits and `_`, not starting with a digit.
pub(crate) fn is_identifier(key: &str) -> bool {
    let mut chars = key.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[derive(Default)]
struct Placeholders {
    named: BTreeSet<String>,
    positional: Option<String>,
}

impl Visitor for Placeholders {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        if let SqlExpr::Value(v) = expr {
            if let SqlValue::Placeholder(text) = &v.value {
                match text.strip_prefix('$') {
                    Some(name) if is_identifier(name) => {
                        self.named.insert(name.to_string());
                    }
                    Some(_) => self.positional = self.positional.take().or(Some(text.clone())),
                    None => {}
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// The variables a SQL text uses, sorted. Found in the parsed SQL, so a `$`
/// in a string or a comment is not one. A positional `$1` is an error.
pub fn placeholders(sql: &str) -> Result<Vec<String>> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    let mut found = Placeholders::default();
    let _ = statements.visit(&mut found);
    if let Some(text) = found.positional {
        bail!("positional placeholders are not supported: found {text}; use a named variable such as $name");
    }
    Ok(found.named.into_iter().collect())
}

/// The tokens of a SQL text, one per line: two texts that differ only in comments and
/// spacing give the same.
pub(crate) fn without_layout(sql: &str) -> Result<String> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize()?;
    let kept = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .map(Token::to_string);
    Ok(kept.collect::<Vec<_>>().join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_placeholders_in_the_ast_only() {
        let sql = "SELECT '$no' AS a, $b FROM t -- $c\nWHERE x = $a LIMIT $n";
        assert_eq!(placeholders(sql).unwrap(), ["a", "b", "n"]);
    }

    #[test]
    fn rejects_positional_placeholders() {
        let e = placeholders("SELECT $1").unwrap_err().to_string();
        assert!(
            e.contains("positional placeholders are not supported"),
            "{e}"
        );
    }
    #[test]
    fn layout_is_comments_and_spacing_but_not_what_a_string_holds() {
        let plain = without_layout("SELECT a, 'x  y' FROM t").unwrap();
        let laid_out = "-- why\nSELECT a /* b */,\n  'x  y'\nFROM t -- end";
        assert_eq!(without_layout(laid_out).unwrap(), plain);
        for other in [
            "SELECT a, 'x y' FROM t",
            "SELECT a, 'x  y' FROM u",
            "SELECT a, \"x  y\" FROM t",
        ] {
            assert_ne!(without_layout(other).unwrap(), plain, "{other}");
        }
    }
}
