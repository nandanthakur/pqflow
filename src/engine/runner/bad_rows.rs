//! Which bad rows are in quarantine after a run, by the kind of model. `outputs/quarantine` takes
//! them out of the SELECT, and writes them.
//!
//! - A window (`lookback`, `refresh`) computes its partitions anew, and with them their bad rows.
//! - A merge by `unique_key` keeps the newest bad version of a key, for as long as it knows no
//!   newer one, good or bad, and the key isn't deleted. The output has the last good one.
//! - A history (`keep_history`) leaves every bad version there. A newer one doesn't take it out:
//!   the source has often overwritten it, so this may be the only copy.
//!
//! A row that a run has read again is back only if it is still bad. Which ones those are depends
//! on `on_vars_change`: with a day per run, the SELECT may not have the bad rows of another day.

use crate::engine::runner::by_value::ByValue;
use crate::engine::runner::erase::Marks;
use crate::engine::runner::late::not_beaten;
use crate::engine::runner::merge::{condition, key_rank};
use crate::outputs::executed_plans::Plans;
use crate::outputs::quarantine::{self, Aside, Keep};
use crate::outputs::row_cache::cache_rows;
use crate::project::dag::Model;
use crate::util::column_types::portable_types;
use anyhow::{bail, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::functions::expr_fn::coalesce;
use datafusion::prelude::*;

/// What the names of the columns that this module adds, and never writes, start with.
const OWN: &str = "__pqflow_aside_";
/// Whether the bad row is one of this run.
const IS_NEW: &str = "__pqflow_aside_is_new";

/// Get the bad rows of a window ready to `put`, before its partitions are. The run has read every row
/// that `is_read`; `replaces` says whether the output has partitions among them.
pub(super) async fn of_window(aside: &mut Aside<'_>, is_read: Expr, replaces: bool) -> Result<()> {
    let Some(found) = aside.found().await? else {
        return Ok(());
    };
    let saved = aside.saved_rows().await?;
    let saved = saved.map(|saved| saved.filter(is_read.is_not_true()));
    let keep = Keep {
        new: None,
        saved: saved.transpose()?,
        known_by: vec![],
        replaces,
    };
    aside.keep(found, keep).await
}

/// The good rows of `df`, the SELECT of a model with a `unique_key`. A row that says that its key
/// is deleted or erased passes without a check: it often has empty columns, and doesn't get into
/// the output.
pub(super) async fn split(
    aside: &mut Aside<'_>,
    model: &Model,
    df: DataFrame,
) -> Result<DataFrame> {
    if model.quarantine.rules.is_empty() {
        return Ok(df);
    }
    let name = &model.name;
    if let Some(field) = (df.schema().fields().iter()).find(|f| f.name().starts_with(OWN)) {
        bail!(
            "model '{name}' has a column named '{}', and its rows in quarantine use names like it",
            field.name()
        );
    }
    let df = portable_types(df)?;
    let mut unchecked: Option<Expr> = None;
    let settings = [
        ("delete_when", &model.deletes.when),
        ("erase_when", &model.erase_when),
    ];
    for (key, when) in settings {
        if let Some(when) = when {
            let met = condition(model, &df, key, when)?.is_true();
            unchecked = Some(match unchecked {
                Some(before) => before.or(met),
                None => met,
            });
        }
    }
    aside.split(df, unchecked).await
}

/// What a merge has read.
pub(super) struct Seen {
    /// Every row that it read but the bad ones.
    pub(super) read: DataFrame,
    /// The newest of each key among them, deleted ones included.
    pub(super) latest: DataFrame,
    /// What the output had; `None` when it is built as a whole.
    pub(super) old: Option<DataFrame>,
    /// With `delete_missing`, the keys of the whole SELECT.
    pub(super) found: Option<DataFrame>,
    /// Which rows of the SELECT it read.
    pub(super) is_read: Expr,
}

/// Stage the bad rows that a merge leaves in quarantine.
pub(super) async fn of_keys(
    aside: &mut Aside<'_>,
    model: &Model,
    updated_at: &str,
    seen: Seen,
    marks: Option<&Marks<'_>>,
) -> Result<()> {
    let Some(found) = aside.found().await? else {
        return Ok(());
    };
    let version = version(model, updated_at);
    let mut saved = match &seen.old {
        Some(_) => aside.saved_rows().await?,
        None => None,
    };
    let had_file = saved.is_some();
    // Usually there is nothing to compare.
    if let Some(rows) = &saved {
        if rows.clone().count().await? == 0 {
            saved = None;
        }
    }
    if found.is_empty() && saved.is_none() {
        let keep = Keep {
            new: None,
            saved: if had_file {
                aside.saved_rows().await?
            } else {
                None
            },
            known_by: vec![],
            replaces: seen.old.is_none(),
        };
        return aside.keep(found, keep).await;
    }
    let mut new = aside.new_rows().await?.distinct()?;
    if let Some(marks) = marks {
        new = marks.without(new)?;
        // One from before the model had these columns may have the key too.
        saved = saved.filter(|rows| marks.can_look_in(rows));
        saved = saved.map(|rows| marks.without(rows)).transpose()?;
    }
    let mut all = new.clone().with_column(IS_NEW, lit(true))?;
    if let Some(saved) = saved {
        let saved = in_types_of(saved, &new, &version)?;
        let mut rest = match model.keeps_old_values() {
            false => saved.filter(seen.is_read.is_not_true())?,
            true => {
                let read = seen.read.select_columns(&version)?;
                without_versions(saved, read.union(new.select_columns(&version)?)?, &version)?
            }
        };
        if let Some(found) = seen.found {
            rest = still_there(model, rest, found)?;
        }
        all = rest.with_column(IS_NEW, lit(false))?.union_by_name(all)?;
    }
    let newest = key_rank(model, &all, updated_at)?.eq(lit(1u64));
    let all = all
        .with_column(&format!("{OWN}is_newest"), newest)?
        .filter(ident(format!("{OWN}is_newest")).or(has_null_key(model)))?
        .drop_columns(&[&format!("{OWN}is_newest")])?;
    let mut all = not_beaten(model, all, &seen.latest, updated_at)?;
    if let (Some(old), Some(_)) = (&seen.old, model.late) {
        all = not_beaten(model, all, old, updated_at)?;
    }
    // Read several times from here on.
    let all = cache_rows(all, &Plans::default()).await?;
    let of = |is_new: Expr| all.clone().filter(is_new)?.drop_columns(&[IS_NEW]);
    let keep = Keep {
        new: Some(of(ident(IS_NEW))?),
        saved: match had_file {
            true => Some(of(not(ident(IS_NEW)))?),
            false => None,
        },
        known_by: known_by(model, updated_at),
        replaces: seen.old.is_none(),
    };
    aside.keep(found, keep).await
}

/// Stage the bad versions that a history leaves in quarantine: all but those that the run has
/// `read` again.
pub(super) async fn of_versions(
    aside: &mut Aside<'_>,
    model: &Model,
    updated_at: &str,
    (read, by_value): (DataFrame, Option<&ByValue>),
    marks: Option<&Marks<'_>>,
    replaces: bool,
) -> Result<()> {
    let Some(found) = aside.found().await? else {
        return Ok(());
    };
    let version = version(model, updated_at);
    let mut new = aside.new_rows().await?.distinct()?;
    let read = read.select_columns(&version)?;
    let read = read.union(new.clone().select_columns(&version)?)?;
    let mut saved = aside.saved_rows().await?;
    if let Some(rows) = saved {
        let same_types = in_types_of(rows.clone(), &new, &version)?;
        let mut rest = without_versions(same_types, read, &version)?;
        // Its time is that of the run, so a bad row that stays as it is would be there once for
        // each run.
        if let Some(by_value) = by_value {
            rest = by_value.changed_but_for(&quarantine::ADDED, rest, new.clone())?;
        }
        if let Some(marks) = marks {
            rest = match marks.can_look_in(&rows) {
                true => marks.without(rest)?,
                false => rest.limit(0, Some(0))?,
            };
        }
        saved = Some(rest);
    }
    if let Some(marks) = marks {
        new = marks.without(new)?;
    }
    let keep = Keep {
        new: Some(new),
        saved,
        known_by: known_by(model, updated_at),
        replaces,
    };
    aside.keep(found, keep).await
}

/// The columns that say which version of a row it is.
fn version<'a>(model: &'a Model, updated_at: &'a str) -> Vec<&'a str> {
    let keys = model.unique_key.iter().map(String::as_str);
    keys.chain([updated_at]).collect()
}

/// The columns by which a bad row is known from an earlier run. One without an `updated_at` of its
/// own has another time in each.
fn known_by<'a>(model: &'a Model, updated_at: &'a str) -> Vec<&'a str> {
    match model.by_value {
        true => model.unique_key.iter().map(String::as_str).collect(),
        false => version(model, updated_at),
    }
}

fn has_null_key(model: &Model) -> Expr {
    let keys = model.unique_key.iter();
    keys.fold(lit(false), |any, key| any.or(ident(key).is_null()))
}

/// `saved` with its `columns` in the types that they have in `new`. One from before the model had
/// the column has a NULL there.
fn in_types_of(saved: DataFrame, new: &DataFrame, columns: &[&str]) -> Result<DataFrame> {
    columns.iter().try_fold(saved, |saved, column| {
        let data_type = new
            .schema()
            .field_with_unqualified_name(column)?
            .data_type();
        let value = match saved.schema().has_column_with_unqualified_name(column) {
            true => ident(*column),
            false => lit(ScalarValue::Null),
        };
        Ok(saved.with_column(column, cast(value, data_type.clone()))?)
    })
}

/// The rows of `saved` whose key is in `found`. One with a NULL there says no key.
fn still_there(model: &Model, saved: DataFrame, found: DataFrame) -> Result<DataFrame> {
    let keys: Vec<&str> = model.unique_key.iter().map(String::as_str).collect();
    let without_key = saved.clone().filter(has_null_key(model))?;
    let there = found.join(saved, JoinType::RightSemi, &keys, &keys, None)?;
    Ok(there.union(without_key)?)
}

/// `rows` without those that have the same values in the columns `version` as one of `read`.
fn without_versions(rows: DataFrame, read: DataFrame, version: &[&str]) -> Result<DataFrame> {
    // A join finds no NULL, so each column is two: its text, and whether it is one.
    let as_text = |(i, column): (usize, &&str)| {
        let text = coalesce(vec![cast(ident(*column), DataType::Utf8), lit("")]);
        [
            text.alias(format!("{OWN}{i}")),
            ident(*column).is_null().alias(format!("{OWN}{i}_null")),
        ]
    };
    let own: Vec<Expr> = version.iter().enumerate().flat_map(as_text).collect();
    let names: Vec<String> = (0..version.len())
        .flat_map(|i| [format!("{OWN}{i}"), format!("{OWN}{i}_null")])
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut with_own: Vec<Expr> = rows
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    with_own.extend(own.clone());
    let read = read.select(own)?.distinct()?;
    let rows = rows.select(with_own)?;
    let rest = read.join(rows, JoinType::RightAnti, &names, &names, None)?;
    Ok(rest.drop_columns(&names)?)
}
