//! `keep_history` with a list of columns: only a change of one of these makes a new version.
//!
//! The merge makes a version of every row, as for a whole history. Here those next to each other
//! that have the same values in the columns become one, from the start of the first to the end of
//! the last. All other columns have the values of the newest row of the key, in its old versions
//! too. Only `updated_at` stays that of the first row, as it says which version comes after which.

use crate::engine::runner::history::in_columns_of;
use crate::project::dag::Model;
use crate::project::settings::{VALID_FROM, VALID_TO};
use crate::util::sql::quote_ident;
use anyhow::Result;
use datafusion::prelude::*;

/// Whether a version differs from the one before it, or starts after a time without one.
const IS_START: &str = "__pqflow_is_start";
/// How many such versions the key has up to this one.
const NUMBER: &str = "__pqflow_number";
/// The end of the last row that is the same version.
const END: &str = "__pqflow_end";

/// `versions`, with all those of each key, in the columns of `select`.
pub(super) fn of_columns(
    model: &Model,
    versions: DataFrame,
    updated_at: &str,
    select: &DataFrame,
) -> Result<DataFrame> {
    let keys: Vec<String> = model.unique_key.iter().map(|k| quote_ident(k)).collect();
    let (keys, time) = (keys.join(", "), quote_ident(updated_at));
    let by_time = format!("PARTITION BY {keys} ORDER BY {time}");
    let differs = model.history_of.iter().map(|column| {
        let column = quote_ident(column);
        format!("{column} IS DISTINCT FROM LAG({column}) OVER ({by_time})")
    });
    // The first of a key has no end before it.
    let is_start = format!(
        "LAG({VALID_TO}) OVER ({by_time}) IS NULL OR LAG({VALID_TO}) OVER ({by_time}) < \
         {VALID_FROM} OR {}",
        differs.collect::<Vec<_>>().join(" OR ")
    );
    let rows = with(versions, IS_START, &is_start)?;
    let number = format!(
        "SUM(CASE WHEN {IS_START} THEN 1 ELSE 0 END) OVER ({by_time} ROWS UNBOUNDED PRECEDING)"
    );
    let rows = with(rows, NUMBER, &number)?;
    let end = format!(
        "FIRST_VALUE({VALID_TO}) OVER (PARTITION BY {keys}, {NUMBER} ORDER BY {time} DESC)"
    );
    let mut rows = with(rows, END, &end)?;
    let kept = [&model.unique_key[..], &model.history_of].concat();
    let own = [updated_at, VALID_FROM, VALID_TO];
    let fields = select.schema().fields().iter();
    let names = fields.map(|field| field.name().as_str());
    for column in names.filter(|c| !own.contains(c) && !kept.iter().any(|k| k == c)) {
        let newest = format!(
            "FIRST_VALUE({}) OVER (PARTITION BY {keys} ORDER BY {time} DESC)",
            quote_ident(column)
        );
        rows = with(rows, column, &newest)?;
    }
    let rows = rows.filter(ident(IS_START))?;
    in_columns_of(select, rows.with_column(VALID_TO, ident(END))?)
}

fn with(rows: DataFrame, column: &str, sql: &str) -> Result<DataFrame> {
    let value = rows.parse_sql_expr(sql)?;
    Ok(rows.with_column(column, value)?)
}
