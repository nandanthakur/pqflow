//! Filters of a query as conditions that a server can run, for the sources that ask one.

use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Operator};
use datafusion::prelude::Expr;

/// Turns the filters that a table is scanned with into conditions in a server's language, SQL or
/// another. A type says how one comparison is written; which filters are safe to send, and how
/// they are taken apart, is the same for all.
///
/// DataFusion has to check the rows again, as `TableProviderFilterPushDown::Inexact` makes it
/// do. So a condition may let too many rows through, but never too few.
pub trait Filters {
    /// Such as a `String` of SQL.
    type Condition;

    /// `column op value`, true for at least every row DataFusion would keep; `None` when that
    /// is not certain. The operators are the six comparisons and any other a filter may hold.
    fn comparison(
        &self,
        column: &str,
        op: Operator,
        value: &ScalarValue,
    ) -> Option<Self::Condition>;

    /// `column` equals one of `values`, of which there is at least one; `None` when `comparison`
    /// gives none for any of them. Most servers look a value up in a list, but try the
    /// conditions of an `OR` one by one for every row.
    fn one_of(&self, column: &str, values: &[&ScalarValue]) -> Option<Self::Condition>;

    /// How long a condition is in a statement, in bytes.
    fn length(condition: &Self::Condition) -> usize;

    /// Joins conditions, never none, with `AND` or `OR`.
    fn joined(&self, op: Operator, conditions: Vec<Self::Condition>) -> Self::Condition;

    /// `filter` as a condition that is true for at least every row DataFusion would keep;
    /// `None` when that is not certain. There is no `NOT`, which would turn extra
    /// rows into missing ones.
    fn condition(&self, filter: &Expr) -> Option<Self::Condition> {
        match filter {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => {
                    let both = vec![self.condition(left)?, self.condition(right)?];
                    Some(self.joined(*op, both))
                }
                _ => match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(value, _)) => {
                        self.comparison(&c.name, *op, value)
                    }
                    (Expr::Literal(value, _), Expr::Column(c)) => {
                        self.comparison(&c.name, op.swap()?, value)
                    }
                    _ => None,
                },
            },
            Expr::Between(between) if !between.negated => {
                let Expr::Column(c) = between.expr.as_ref() else {
                    return None;
                };
                let (Expr::Literal(low, _), Expr::Literal(high, _)) =
                    (between.low.as_ref(), between.high.as_ref())
                else {
                    return None;
                };
                let both = vec![
                    self.comparison(&c.name, Operator::GtEq, low)?,
                    self.comparison(&c.name, Operator::LtEq, high)?,
                ];
                Some(self.joined(Operator::And, both))
            }
            Expr::InList(list) if !list.negated && !list.list.is_empty() => {
                let Expr::Column(c) = list.expr.as_ref() else {
                    return None;
                };
                let values = list
                    .list
                    .iter()
                    .map(|item| match item {
                        Expr::Literal(value, _) => Some(value),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                self.one_of(&c.name, &values)
            }
            _ => None,
        }
    }

    /// The conditions of a statement that has `room` bytes left. One that doesn't fit is left
    /// out, which is safe because DataFusion checks the rows again.
    fn conditions(&self, filters: &[Expr], mut room: usize) -> Vec<Self::Condition> {
        let conditions = filters.iter().filter_map(|filter| self.condition(filter));
        conditions
            .filter(
                |condition| match room.checked_sub(Self::length(condition)) {
                    Some(left) => {
                        room = left;
                        true
                    }
                    None => false,
                },
            )
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    /// Whole numbers only.
    struct Numbers;

    impl Filters for Numbers {
        type Condition = String;

        fn comparison(&self, column: &str, op: Operator, value: &ScalarValue) -> Option<String> {
            let ScalarValue::Int64(Some(value)) = value else {
                return None;
            };
            Some(format!("{column} {op} {value}"))
        }

        fn one_of(&self, column: &str, values: &[&ScalarValue]) -> Option<String> {
            let each = values.iter();
            let each = each.map(|value| self.comparison(column, Operator::Eq, value));
            Some(self.joined(Operator::Or, each.collect::<Option<_>>()?))
        }

        fn length(condition: &String) -> usize {
            condition.len()
        }

        fn joined(&self, op: Operator, conditions: Vec<String>) -> String {
            format!("({})", conditions.join(&format!(" {op} ")))
        }
    }

    #[test]
    fn only_filters_that_are_certain_become_conditions() {
        let (a, one, two) = (|| col("a"), || lit(1_i64), || lit(2_i64));
        for (filter, expected) in [
            (one().lt(a()), Some("a > 1")),
            (a().between(one(), two()), Some("(a >= 1 AND a <= 2)")),
            (
                a().in_list(vec![one(), two()], false),
                Some("(a = 1 OR a = 2)"),
            ),
            (a().eq(one()).or(a().eq(two())), Some("(a = 1 OR a = 2)")),
            // Part of an `OR` alone would lose rows, and so would the opposite of a condition.
            (a().eq(one()).or(a().eq(lit("x"))), None),
            (a().in_list(vec![one()], true), None),
            (a().not_between(one(), two()), None),
            (a().eq(col("b")), None),
        ] {
            assert_eq!(Numbers.condition(&filter).as_deref(), expected, "{filter}");
        }
    }

    #[test]
    fn a_condition_without_room_is_left_out() {
        let filters = [
            col("a").eq(lit(1_i64)),
            col("a").lt(lit(1_000_000_i64)),
            col("b").eq(lit(2_i64)),
        ];
        assert_eq!(Numbers.conditions(&filters, 10), ["a = 1", "b = 2"]);
    }
}
