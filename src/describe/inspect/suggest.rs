//! The settings an output's own numbers point to. A reason states only what
//! was measured, never a saving.
//!
//! Each suggestion is a function, with its thresholds as constants above it.

use super::facts::{ColumnFacts, FileFacts};
use super::{Column, SortEntry, Suggestion, Totals};
use crate::project::dag::Model;
use crate::util::units::{human_bytes, thousands};
use std::collections::BTreeMap;

/// A smaller output gets no suggestion: it has nothing worth tuning.
const SIZE_FLOOR_BYTES: u64 = 1024 * 1024;
const MANY_FILES_MIN: u64 = 10;
const SMALL_FILE_BYTES: u64 = 8 * 1024 * 1024;
/// A column below this percent of the output isn't worth a setting.
const MIN_COLUMN_SHARE: f64 = 1.0;
const LARGE_ROW_GROUP_ROWS: u64 = 100_000;
/// The suggested `max_page_rows`, and the page size (twice it) that prompts it.
const PAGE_ROWS: u64 = 5_000;
const ROW_GROUPS_PER_FILE: u64 = 8;
const ROW_GROUP_STEP: u64 = 1_000;

pub(super) fn suggestions(
    model: &Model,
    files: &[FileFacts],
    totals: &Totals,
    columns: &[Column],
    recorded: Option<&[SortEntry]>,
) -> Vec<Suggestion> {
    if totals.bytes < SIZE_FLOOR_BYTES {
        return Vec::new();
    }
    [
        many_small_files(model, files, totals),
        add_sort_by(model, files, columns, recorded),
        delta_encoding(model, files, columns),
        smaller_row_groups(files, totals),
        smaller_pages(model, files, totals, columns, recorded),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Compacting leaves one file per directory, or per `target_rows_per_file`
/// rows, so it is only suggested when that is at most half of today's files.
fn many_small_files(model: &Model, files: &[FileFacts], totals: &Totals) -> Option<Suggestion> {
    let average = totals.bytes / totals.files;
    if totals.files < MANY_FILES_MIN || average >= SMALL_FILE_BYTES {
        return None;
    }
    let mut rows: BTreeMap<&str, u64> = BTreeMap::new();
    for file in files {
        *rows.entry(&file.directory).or_default() += file.rows;
    }
    let after: u64 = rows
        .values()
        .map(|rows| {
            model
                .target_rows_per_file
                .map_or(1, |target| rows.div_ceil(target as u64).max(1))
        })
        .sum();
    (after * 2 <= totals.files).then(|| Suggestion {
        id: "many_small_files",
        reason: format!(
            "{} files average {} each. Compacting leaves {}.",
            totals.files,
            human_bytes(average),
            after
        ),
        setting: format!("pqflow compact {}", model.name),
    })
}

fn add_sort_by(
    model: &Model,
    files: &[FileFacts],
    columns: &[Column],
    recorded: Option<&[SortEntry]>,
) -> Option<Suggestion> {
    if recorded.is_some() || !model.sort_by.is_empty() {
        return None;
    }
    let ordered: Vec<&str> = columns
        .iter()
        .filter(|c| pages_in_order(files, &c.name, false) || pages_in_order(files, &c.name, true))
        .map(|c| c.name.as_str())
        .collect();
    let already = if ordered.is_empty() {
        String::new()
    } else {
        format!(" (already in order: {})", ordered.join(", "))
    };
    Some(Suggestion {
        id: "add_sort_by",
        reason: format!(
            "The files record no sort order{already}. Which column do most queries filter on? \
             Sorting by it lets them skip data."
        ),
        setting: "sort_by = [\"<that column>\"]".to_string(),
    })
}

fn delta_encoding(model: &Model, files: &[FileFacts], columns: &[Column]) -> Option<Suggestion> {
    let set = model.parquet.encodings.as_ref();
    let found: Vec<&Column> = columns
        .iter()
        .filter(|c| {
            matches!(c.physical_type.as_str(), "INT32" | "INT64")
                && c.logical_type.as_deref() != Some("Decimal")
                && c.share.is_some_and(|share| share >= MIN_COLUMN_SHARE)
                && !c.encodings.iter().any(|e| e == "DELTA_BINARY_PACKED")
                && set.is_none_or(|set| !set.contains_key(&c.name))
                && every_paged_file(files, &c.name, |f| f.increasing)
        })
        .collect();
    if found.is_empty() {
        return None;
    }
    let list = |text: fn(&Column) -> String| -> String {
        found.iter().map(|c| text(c)).collect::<Vec<_>>().join(", ")
    };
    Some(Suggestion {
        id: "delta_encoding",
        reason: format!(
            "Values increase from page to page and aren't delta encoded: {}.",
            list(|c| format!(
                "{} ({:.1}% of the size)",
                c.name,
                c.share.unwrap_or_default()
            ))
        ),
        setting: format!(
            "encodings = {{ {} }}",
            list(|c| format!("{} = \"delta_binary_packed\"", toml_key(&c.name)))
        ),
    })
}

/// A column name as a TOML key: quoted unless it is a bare key.
fn toml_key(name: &str) -> String {
    let bare = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    if !name.is_empty() && name.chars().all(bare) {
        name.to_string()
    } else {
        toml::Value::from(name).to_string()
    }
}

fn smaller_row_groups(files: &[FileFacts], totals: &Totals) -> Option<Suggestion> {
    let filtered: Vec<&str> = files
        .iter()
        .flat_map(|f| &f.columns)
        .filter(|c| c.bloom_filter)
        .map(|c| c.name.as_str())
        .collect();
    let size = totals.rows / ROW_GROUPS_PER_FILE / ROW_GROUP_STEP * ROW_GROUP_STEP;
    if filtered.is_empty() || totals.row_groups != 1 || size == 0 {
        return None;
    }
    Some(Suggestion {
        id: "smaller_row_groups",
        reason: format!(
            "The bloom filter on {} covers a single row group of {} rows, so a match skips \
             nothing. {} rows a group is a starting point.",
            filtered.join(", "),
            thousands(totals.rows),
            thousands(size)
        ),
        setting: format!("max_row_group_size = {size}"),
    })
}

fn smaller_pages(
    model: &Model,
    files: &[FileFacts],
    totals: &Totals,
    columns: &[Column],
    recorded: Option<&[SortEntry]>,
) -> Option<Suggestion> {
    let (name, descending) = match (recorded.and_then(<[_]>::first), model.sort_by.first()) {
        (Some(key), _) => (&key.column, key.direction == "DESC"),
        (None, Some(key)) => (&key.column, key.descending),
        (None, None) => return None,
    };
    let column = columns.iter().find(|c| c.name == *name)?;
    if model.parquet.max_page_rows.is_some()
        || column.pages == 0
        || totals.rows / totals.row_groups.max(1) < LARGE_ROW_GROUP_ROWS
        || totals.rows / column.pages < 2 * PAGE_ROWS
        || !pages_in_order(files, name, descending)
    {
        return None;
    }
    Some(Suggestion {
        id: "smaller_pages",
        reason: format!(
            "The files are sorted by {name}, and its pages hold {} rows on average. A lookup \
             reads whole pages; {} rows is a starting point.",
            thousands(totals.rows / column.pages),
            thousands(PAGE_ROWS)
        ),
        setting: format!("max_page_rows = {PAGE_ROWS}"),
    })
}

fn pages_in_order(files: &[FileFacts], column: &str, descending: bool) -> bool {
    let holds = if descending {
        |c: &ColumnFacts| c.descending
    } else {
        |c: &ColumnFacts| c.ascending
    };
    every_paged_file(files, column, holds)
}

/// Whether `holds` for the column in every file where it has several pages,
/// and there is such a file. A one-page file has no order to show.
fn every_paged_file(files: &[FileFacts], column: &str, holds: fn(&ColumnFacts) -> bool) -> bool {
    let mut paged = files
        .iter()
        .flat_map(|f| &f.columns)
        .filter(|c| c.name == column && c.page_ranges.len() > 1)
        .peekable();
    paged.peek().is_some() && paged.all(holds)
}
