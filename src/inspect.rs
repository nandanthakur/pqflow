//! `pqflow inspect <model>`: a built output's Parquet layout and the settings
//! its numbers point to. It reads only footers and page indexes, takes no
//! lock and writes nothing.

mod facts;
mod suggest;

use crate::config::Config;
use crate::dag::{Dag, Model, SortKey};
use crate::location::Location;
use crate::output_paths::{model_output, output_root};
use crate::remote_output::listed_objects;
use crate::report::{human_bytes, thousands};
use crate::sources::base_context;
use crate::state::read_saved;
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use facts::{file_facts, overlap_percent, ColumnFacts, FileFacts, Range};
use serde::Serialize;
use std::collections::BTreeSet;
use std::path::Path;

const PARALLEL_READS: usize = 16;

pub const NO_SUGGESTIONS: &str = "No suggestions: nothing here points to a setting to change.";

#[derive(Serialize)]
pub struct Report {
    pub model: String,
    pub output: String,
    pub kind: &'static str,
    pub totals: Totals,
    pub columns: Vec<Column>,
    pub sort: SortLayout,
    pub suggestions: Vec<Suggestion>,
}

#[derive(Serialize)]
pub struct Totals {
    pub files: u64,
    pub rows: u64,
    pub bytes: u64,
    pub row_groups: u64,
    pub avg_rows_per_file: Option<f64>,
    pub avg_rows_per_row_group: Option<f64>,
}

#[derive(Serialize)]
pub struct Column {
    pub name: String,
    pub physical_type: String,
    pub logical_type: Option<String>,
    pub compressed_bytes: u64,
    /// Percent of the compressed size of all columns.
    pub share: Option<f64>,
    pub compression_ratio: Option<f64>,
    pub encodings: Vec<String>,
    pub bloom_filter: bool,
    pub page_stats: bool,
    pub pages: u64,
    /// Files that have the column.
    pub files: u64,
    pub overlap: Overlap,
}

#[derive(Serialize)]
pub struct Overlap {
    /// Average percent of the other row groups that one row group's min/max
    /// range overlaps: near 0 when a filter can skip most, 100 when none.
    pub row_groups: Option<f64>,
    pub pages: Option<f64>,
}

#[derive(Serialize)]
pub struct SortLayout {
    /// The order every row group of every file says it has.
    pub recorded: Option<Vec<SortEntry>>,
    pub configured: Option<Vec<SortEntry>>,
}

#[derive(Serialize, Debug, Clone, PartialEq)]
pub struct SortEntry {
    pub column: String,
    pub direction: &'static str,
}

#[derive(Serialize)]
pub struct Suggestion {
    pub id: &'static str,
    pub reason: String,
    pub setting: String,
}

pub async fn inspect(project: &Path, cfg: &Config, dag: &Dag, name: &str) -> Result<Report> {
    let model = dag
        .get(name)
        .with_context(|| format!("unknown model '{name}'"))?;
    if !model.has_output() {
        bail!("model '{name}' is a view and has no output to inspect");
    }
    let out = model_output(project, cfg, model)?;
    let ctx = base_context(project, cfg)?;
    let root = output_root(project, cfg)?;
    let state = read_saved(&ctx, &root).await?;
    let listed = state.output_list(name);
    let files = output_files(&ctx, model, &out, listed)
        .await
        .with_context(|| format!("model '{name}'"))?;
    if files.is_empty() {
        bail!("model '{name}' has not been built; run `pqflow run` first");
    }
    let mut facts = Vec::new();
    // A few at a time: a directory may hold thousands of remote files.
    for batch in files.chunks(PARALLEL_READS) {
        let reads: Vec<_> = batch
            .iter()
            .cloned()
            .map(|(file, size)| {
                let ctx = ctx.clone();
                tokio::spawn(async move { file_facts(&ctx, &file, size).await })
            })
            .collect();
        for (read, (file, _)) in reads.into_iter().zip(batch) {
            let read = read.await?;
            facts.push(read.with_context(|| format!("model '{name}': reading {}", file.url()))?);
        }
    }
    Ok(report(model, &out, &facts))
}

/// Every `.parquet` file of the output with its size, in path order; empty
/// when the output is not built.
async fn output_files(
    ctx: &SessionContext,
    model: &Model,
    out: &Location,
    listed: Option<&[String]>,
) -> Result<Vec<(Location, u64)>> {
    let mut files = match out {
        Location::Remote { .. } if model.writes_directory() && listed.is_some() => {
            listed_objects(ctx, out, listed.unwrap_or_default())
                .await?
                .into_iter()
                .map(|(path, meta)| (out.join(&path), meta.size))
                .collect()
        }
        Location::Remote { .. } => out
            .object_metas(ctx)
            .await?
            .into_iter()
            .map(|(location, meta)| (location, meta.size))
            .collect(),
        Location::Local(path) if model.writes_directory() => {
            let mut files = Vec::new();
            for file in out.files(ctx).await? {
                if let Location::Local(p) = &file {
                    let size = std::fs::metadata(p)
                        .with_context(|| format!("reading {}", p.display()))?
                        .len();
                    files.push((file, size));
                }
            }
            files
        }
        Location::Local(path) => match std::fs::metadata(path) {
            Ok(meta) if meta.is_file() => vec![(out.clone(), meta.len())],
            _ => Vec::new(),
        },
    };
    files.retain(|(file, _)| file.url().ends_with(".parquet"));
    files.sort_by_key(|(file, _)| file.url());
    Ok(files)
}

fn average(sum: u64, count: u64) -> Option<f64> {
    (count > 0).then_some(sum as f64 / count as f64)
}

fn sort_entries(keys: &[SortKey]) -> Option<Vec<SortEntry>> {
    (!keys.is_empty()).then(|| {
        keys.iter()
            .map(|k| SortEntry {
                column: k.column.clone(),
                direction: k.direction(),
            })
            .collect()
    })
}

fn report(model: &Model, out: &Location, files: &[FileFacts]) -> Report {
    let rows: u64 = files.iter().map(|f| f.rows).sum();
    let bytes: u64 = files.iter().map(|f| f.size).sum();
    let row_groups: u64 = files.iter().map(|f| f.row_groups).sum();
    let totals = Totals {
        files: files.len() as u64,
        rows,
        bytes,
        row_groups,
        avg_rows_per_file: average(rows, files.len() as u64),
        avg_rows_per_row_group: average(rows, row_groups),
    };

    let mut names: Vec<&str> = Vec::new();
    for column in files.iter().flat_map(|f| &f.columns) {
        if !names.contains(&column.name.as_str()) {
            names.push(&column.name);
        }
    }
    let all_compressed: u64 = files
        .iter()
        .flat_map(|f| &f.columns)
        .map(|c| c.compressed)
        .sum();
    let columns: Vec<Column> = names
        .into_iter()
        .map(|name| {
            let parts: Vec<&ColumnFacts> = files
                .iter()
                .flat_map(|f| f.columns.iter().filter(|c| c.name == name))
                .collect();
            let compressed: u64 = parts.iter().map(|c| c.compressed).sum();
            let uncompressed: u64 = parts.iter().map(|c| c.uncompressed).sum();
            let ranges = |pick: fn(&ColumnFacts) -> &Vec<Range>| -> Vec<&Range> {
                parts.iter().flat_map(|c| pick(c)).collect()
            };
            Column {
                name: name.to_string(),
                physical_type: parts[0].physical_type.clone(),
                logical_type: parts[0].logical_type.clone(),
                compressed_bytes: compressed,
                share: (all_compressed > 0)
                    .then_some(compressed as f64 * 100.0 / all_compressed as f64),
                compression_ratio: (compressed > 0)
                    .then_some(uncompressed as f64 / compressed as f64),
                encodings: parts
                    .iter()
                    .flat_map(|c| c.encodings.iter().cloned())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect(),
                bloom_filter: parts.iter().any(|c| c.bloom_filter),
                page_stats: parts.iter().any(|c| c.page_stats),
                pages: parts.iter().map(|c| c.pages).sum(),
                files: parts.len() as u64,
                overlap: Overlap {
                    row_groups: overlap_percent(&ranges(|c| &c.row_group_ranges)),
                    pages: overlap_percent(&ranges(|c| &c.page_ranges)),
                },
            }
        })
        .collect();

    let recorded = recorded_sort(files);
    let suggestions = suggest::suggestions(model, files, &totals, &columns, recorded.as_deref());
    Report {
        model: model.name.clone(),
        output: out.url(),
        kind: if model.writes_directory() {
            "directory"
        } else {
            "file"
        },
        totals,
        columns,
        sort: SortLayout {
            recorded,
            configured: sort_entries(&model.sort_by),
        },
        suggestions,
    }
}

/// The order every row group of every file records, when they all record the same.
fn recorded_sort(files: &[FileFacts]) -> Option<Vec<SortEntry>> {
    let mut groups = files.iter().flat_map(|f| &f.sorting);
    let first = groups.next()?.as_ref()?;
    groups
        .all(|g| g.as_ref() == Some(first))
        .then(|| first.clone())
        .filter(|order| !order.is_empty())
}

fn count(n: u64, what: &str) -> String {
    format!("{} {what}{}", thousands(n), if n == 1 { "" } else { "s" })
}

fn rows(value: Option<f64>) -> String {
    value.map_or("n/a".to_string(), |v| thousands(v.round() as u64))
}

fn percent(value: Option<f64>) -> String {
    value.map_or("n/a".to_string(), |v| format!("{v:.1}%"))
}

fn sort_text(sort: &Option<Vec<SortEntry>>, none: &str) -> String {
    sort.as_ref().map_or(none.to_string(), |keys| {
        keys.iter()
            .map(|k| format!("{} {}", k.column, k.direction))
            .collect::<Vec<_>>()
            .join(", ")
    })
}

/// The report as text: totals, columns, sort order, suggestions.
pub fn render(report: &Report) -> String {
    let t = &report.totals;
    let mut out = format!(
        "{} -> {}\n\n{}, {}, {}, {}\n{} rows per file, {} per row group on \
         average\n\n",
        report.model,
        report.output,
        count(t.files, "file"),
        count(t.rows, "row"),
        human_bytes(t.bytes),
        count(t.row_groups, "row group"),
        rows(t.avg_rows_per_file),
        rows(t.avg_rows_per_row_group),
    );
    out += &column_table(report);
    let sort = &report.sort;
    out += &format!(
        "\nsort order in the files: {}\nsort_by setting: {}\n\n",
        sort_text(&sort.recorded, "none recorded"),
        sort_text(&sort.configured, "none"),
    );
    if report.suggestions.is_empty() {
        out += &format!("{NO_SUGGESTIONS}\n");
        return out;
    }
    out += "Suggestions\n";
    for (i, s) in report.suggestions.iter().enumerate() {
        out += &format!("{}. {}\n   {}\n", i + 1, s.reason, s.setting);
    }
    out
}

/// One line per column. The overlap columns say how much of the output a
/// filter on that column still reads.
fn column_table(report: &Report) -> String {
    let yes_no = |b: bool| if b { "yes" } else { "no" }.to_string();
    let header = [
        "column",
        "type",
        "size",
        "share",
        "ratio",
        "encodings",
        "bloom",
        "page stats",
        "row group overlap",
        "page overlap",
    ]
    .map(String::from)
    .to_vec();
    let mut lines = vec![header];
    for c in &report.columns {
        let partial = if c.files < report.totals.files {
            format!(" (in {} of {} files)", c.files, report.totals.files)
        } else {
            String::new()
        };
        let logical = c.logical_type.as_ref().map(|l| format!(" ({l})"));
        lines.push(vec![
            format!("{}{partial}", c.name),
            format!("{}{}", c.physical_type, logical.unwrap_or_default()),
            human_bytes(c.compressed_bytes),
            percent(c.share),
            c.compression_ratio
                .map_or("n/a".to_string(), |r| format!("{r:.1}x")),
            c.encodings.join(" "),
            yes_no(c.bloom_filter),
            yes_no(c.page_stats),
            percent(c.overlap.row_groups),
            percent(c.overlap.pages),
        ]);
    }
    let widths: Vec<usize> = (0..lines[0].len())
        .map(|i| {
            lines
                .iter()
                .map(|l| l[i].chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    let mut out = String::new();
    for line in &lines {
        let cells: Vec<String> = line
            .iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        out += cells.join("  ").trim_end();
        out.push('\n');
    }
    out
}

pub fn to_json(report: &Report) -> Result<String> {
    Ok(serde_json::to_string_pretty(report)?)
}
