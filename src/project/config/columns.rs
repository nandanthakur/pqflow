//! `[columns.<table>]`: what a column means, tags such as `personal`, and a mask for its values.
//!
//! A description and a tag are only for the catalog. A mask is put around the SQL of its model
//! before anything else reads it, as the calls of `[functions]` are replaced. So the output, its
//! snapshots and quarantine, a published copy and the models that read it never have the value.
//!
//! Tests: `tests/it/columns.rs`.

use super::functions::{expression, Expanded, Functions, Shared, Text};
use super::header::after_header;
use crate::util::sql::quote_ident;
use anyhow::{Context, Result};
use datafusion::sql::sqlparser::tokenizer::Token;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Table -> column -> what is known of it.
pub type Columns = BTreeMap<String, BTreeMap<String, ColumnNotes>>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnNotes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub tags: BTreeSet<String>,
    /// An SQL expression that takes the place of each value that isn't NULL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mask: Option<String>,
}

/// The SQL of the model `name` with its masks and functions in it; `None` when it has neither.
pub(super) fn expand(
    (columns, functions): (&Columns, &Functions),
    name: &str,
    written: &str,
) -> Result<Option<Expanded>> {
    let Some(masked) = masked(columns, name, written)? else {
        return functions.expand(written);
    };
    let expanded = functions.expand(&masked)?;
    let (sql, functions) = match expanded {
        Some(Expanded { sql, shared }) => (sql, shared.functions),
        None => (masked, BTreeSet::new()),
    };
    let shared = Shared {
        written: written.to_string(),
        functions,
        masks: Some(name.to_string()),
    };
    Ok(Some(Expanded { sql, shared }))
}

fn masked(columns: &Columns, name: &str, sql: &str) -> Result<Option<String>> {
    let notes = columns.get(name).into_iter().flatten();
    let masks = notes.filter_map(|(column, notes)| Some((column, notes.mask.as_ref()?)));
    let masks = masks.map(|(column, mask)| {
        expression(mask).with_context(|| format!("the mask of [columns.{name}] {column}"))?;
        let column = quote_ident(column);
        // A mask may end with a comment, which goes to the end of its line.
        Ok(format!(
            "CASE WHEN {column} IS NOT NULL THEN ({mask}\n) END AS {column}"
        ))
    });
    let masks = masks.collect::<Result<Vec<_>>>()?;
    if masks.is_empty() {
        return Ok(None);
    }
    // The header stays at the top, where it is read.
    let (header, body) = sql.split_at(after_header(sql));
    let Ok(text) = Text::of(body) else {
        // It has no tokens, so what reads it next says what is wrong with it.
        return Ok(None);
    };
    let is_sql = |token: &Token| !matches!(token, Token::Whitespace(_) | Token::EOF);
    let last = text.tokens.iter().rfind(|(token, _)| is_sql(token));
    let end = match last {
        Some((Token::SemiColon, place)) => place.start,
        _ => body.len(),
    };
    Ok(Some(format!(
        "{header}SELECT * REPLACE ({}) FROM ({}\n)",
        masks.join(", "),
        &body[..end]
    )))
}
