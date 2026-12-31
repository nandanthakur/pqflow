//! Whether SQL asks for the time, so that its result can change although nothing it reads does.
//! Found in the parsed SQL, so `now()` in a string or a comment is none.
//!
//! `random()` and `uuid()` give other values each time too, but nobody waits for the next one.

use datafusion::sql::sqlparser::ast::{
    DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem, SetExpr,
    Statement, Value, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use std::ops::ControlFlow;

/// How soon a result can be another one. The later of two is the one that counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Clock {
    /// When the day is another one, in UTC as DataFusion's `current_date`.
    Day,
    /// At any time.
    Moment,
}

/// What a SQL text asks of the clock.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Clocks {
    pub(crate) anywhere: Option<Clock>,
    /// Without the columns that are just `now()`, such as `now() AS loaded_at`. In a table that is
    /// when it was built, which stays true. In a view it is the time of whoever reads it.
    pub(crate) in_a_table: Option<Clock>,
}

pub(crate) fn clocks(sql: &str) -> Result<Clocks, ParserError> {
    let mut statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    let anywhere = asked_for(&statements);
    for statement in &mut statements {
        if let Statement::Query(query) = statement {
            leave_out_build_times(&mut query.body);
        }
    }
    let in_a_table = asked_for(&statements);
    Ok(Clocks {
        anywhere,
        in_a_table,
    })
}

fn asked_for(statements: &Vec<Statement>) -> Option<Clock> {
    let mut found = Found::default();
    let _ = statements.visit(&mut found);
    found.clock
}

#[derive(Default)]
struct Found {
    clock: Option<Clock>,
    /// Inside how many expressions that make a day of `now()`.
    in_day: usize,
}

impl Visitor for Found {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.in_day += usize::from(is_day_of_now(expr));
        let clock = match clock_of(expr) {
            Some(Clock::Moment) if self.in_day > 0 => Some(Clock::Day),
            clock => clock,
        };
        self.clock = self.clock.max(clock);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.in_day -= usize::from(is_day_of_now(expr));
        ControlFlow::Continue(())
    }
}

/// The names of DataFusion's functions, and their other ones.
fn clock_of(expr: &Expr) -> Option<Clock> {
    let Expr::Function(function) = expr else {
        return None;
    };
    match name(function).as_str() {
        "now" | "current_timestamp" | "current_time" => Some(Clock::Moment),
        "current_date" | "today" => Some(Clock::Day),
        _ => None,
    }
}

fn name(function: &Function) -> String {
    function.name.to_string().to_lowercase()
}

fn is_now(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_now(inner),
        _ => clock_of(expr) == Some(Clock::Moment),
    }
}

/// `CAST(now() AS DATE)`, or `date_trunc('month', now())` with a day or more.
fn is_day_of_now(expr: &Expr) -> bool {
    match expr {
        Expr::Cast {
            expr, data_type, ..
        } => *data_type == DataType::Date && is_now(expr),
        Expr::Function(function) if name(function) == "date_trunc" => {
            let FunctionArguments::List(list) = &function.args else {
                return false;
            };
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(unit))), FunctionArg::Unnamed(FunctionArgExpr::Expr(time))] =
                list.args.as_slice()
            else {
                return false;
            };
            let Value::SingleQuotedString(unit) = &unit.value else {
                return false;
            };
            let units = ["day", "week", "month", "quarter", "year"];
            units.contains(&unit.to_lowercase().as_str()) && is_now(time)
        }
        _ => false,
    }
}

/// Put NULL for each column of the outermost SELECT that is just `now()`.
fn leave_out_build_times(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } = item
                {
                    if is_build_time(expr) {
                        *expr = Expr::Value(Value::Null.into());
                    }
                }
            }
        }
        SetExpr::Query(query) => leave_out_build_times(&mut query.body),
        SetExpr::SetOperation { left, right, .. } => {
            leave_out_build_times(left);
            leave_out_build_times(right);
        }
        _ => {}
    }
}

/// `now()`, also cast to another type. A day isn't one: a model of today is another tomorrow.
fn is_build_time(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_build_time(inner),
        Expr::Cast {
            expr, data_type, ..
        } => *data_type != DataType::Date && is_build_time(expr),
        _ => is_now(expr),
    }
}

#[cfg(test)]
mod tests {
    use super::Clock::{Day, Moment};
    use super::*;

    #[test]
    fn finds_the_functions_by_all_their_names() {
        for (condition, expected) in [
            ("due < now()", Some(Moment)),
            ("due < NOW()", Some(Moment)),
            ("due < current_timestamp", Some(Moment)),
            ("due < CURRENT_TIMESTAMP()", Some(Moment)),
            ("at < current_time", Some(Moment)),
            ("day < current_date", Some(Day)),
            ("day < current_date()", Some(Day)),
            ("day < today()", Some(Day)),
            ("day < CAST(now() AS DATE)", Some(Day)),
            ("day < (now())::date - 7", Some(Day)),
            ("day < date_trunc('Month', now())", Some(Day)),
            ("at < date_trunc('hour', now())", Some(Moment)),
            ("day < current_date AND due < now()", Some(Moment)),
            ("CAST(now() AS DATE) = day AND due < now()", Some(Moment)),
            // Another day somewhere else than in UTC.
            (
                "day < CAST(now() AT TIME ZONE 'Asia/Tokyo' AS DATE)",
                Some(Moment),
            ),
            ("id IN (SELECT id FROM u WHERE due < now())", Some(Moment)),
            ("a = 'now()' AND now < today -- now()", None),
            ("random() < 0.5", None),
        ] {
            let sql = format!("SELECT * FROM t WHERE {condition}");
            let found = clocks(&sql).unwrap();
            assert_eq!(found.anywhere, expected, "{condition}");
            assert_eq!(found.in_a_table, expected, "{condition}");
        }
    }

    #[test]
    fn a_column_that_is_just_now_says_when_the_table_was_built() {
        for (sql, in_a_table) in [
            ("SELECT id, now() AS loaded_at FROM t", None),
            ("SELECT now(), CAST((now()) AS TIMESTAMP) AS b FROM t", None),
            (
                "SELECT 1, now() UNION ALL (SELECT 2, current_timestamp)",
                None,
            ),
            (
                "SELECT now() AS a, due < now() AS late FROM t",
                Some(Moment),
            ),
            ("SELECT now() - due AS age FROM t", Some(Moment)),
            ("SELECT CAST(now() AS DATE) AS day FROM t", Some(Day)),
            (
                "SELECT * FROM (SELECT now() AS at FROM t) WHERE due < at",
                Some(Moment),
            ),
            (
                "WITH a AS (SELECT now() AS at FROM t) SELECT at FROM a",
                Some(Moment),
            ),
        ] {
            let found = clocks(sql).unwrap();
            assert!(found.anywhere.is_some(), "{sql}");
            assert_eq!(found.in_a_table, in_a_table, "{sql}");
        }
        let day = clocks("SELECT current_date AS day FROM t").unwrap();
        assert_eq!(day.in_a_table, Some(Day));
    }
}
