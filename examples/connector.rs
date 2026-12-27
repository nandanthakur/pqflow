//! A type of source and a type of destination for pqflow, to start your own from:
//!
//! ```toml
//! [sources]
//! inbox = { type = "folder", path = "inbox" }          # the files in a folder, one row each
//!
//! [models.large_files]
//! publish = { type = "markdown", path = "large.md" }   # a table in a text file
//! ```
//!
//! `cargo run --example connector -- path/to/project` runs a project that uses them.
//! `docs/connectors.md` explains the traits, and `tests/it/connector_example.rs` tests this file.

use anyhow::{Context, Result};
use pqflow::connector::{
    BoxFuture, Destination, DestinationType, Opening, Place, Rows, Settings, Source, SourceType,
    Written,
};
use pqflow::datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use pqflow::datafusion::arrow::util::display::array_value_to_string;
use pqflow::datafusion::catalog::TableProvider;
use pqflow::datafusion::datasource::MemTable;
use pqflow::{Loader, Project, RunOptions};
use std::path::Path;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<()> {
    let folder = std::env::args().nth(1).unwrap_or_else(|| ".".to_string());
    let project = with_connectors(Project::loader(folder)).load()?;
    project.run(&RunOptions::default()).await?;
    Ok(())
}

pub fn with_connectors(loader: Loader) -> Loader {
    loader.source_type(Folder).destination_type(Markdown)
}

/// `{ type = "folder", path = "..." }`
pub struct Folder;

struct FolderSource {
    path: String,
}

impl SourceType for Folder {
    fn name(&self) -> &str {
        "folder"
    }

    fn variables(&self) -> &[&str] {
        &["path"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        settings.only(&["path"])?;
        let path = settings.text("path")?.to_string();
        Ok(Arc::new(FolderSource { path }))
    }
}

impl Source for FolderSource {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            let rows = files_in(&opening.project.join(&self.path)).await?;
            let table = MemTable::try_new(rows.schema(), vec![vec![rows]])?;
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }

    fn place(&self) -> Place {
        Place::Table(self.path.clone())
    }

    /// The rows are in memory once it is open.
    fn reads_on_open(&self) -> bool {
        true
    }
}

async fn files_in(folder: &Path) -> Result<RecordBatch> {
    let listing = || format!("listing the folder {}", folder.display());
    let mut entries = tokio::fs::read_dir(folder).await.with_context(listing)?;
    let mut files = Vec::new();
    while let Some(entry) = entries.next_entry().await.with_context(listing)? {
        let about = entry.metadata().await.with_context(listing)?;
        if about.is_file() {
            let name = entry.file_name().to_string_lossy().into_owned();
            files.push((name, i64::try_from(about.len())?));
        }
    }
    files.sort();
    let names = StringArray::from_iter_values(files.iter().map(|(name, _)| name));
    let sizes = Int64Array::from_iter_values(files.iter().map(|(_, bytes)| *bytes));
    let columns: [(&str, ArrayRef); 2] = [("name", Arc::new(names)), ("bytes", Arc::new(sizes))];
    Ok(RecordBatch::try_from_iter(columns)?)
}

/// `{ type = "markdown", path = "..." }`
pub struct Markdown;

struct MarkdownFile {
    path: String,
}

impl DestinationType for Markdown {
    fn name(&self) -> &str {
        "markdown"
    }

    fn variables(&self) -> &[&str] {
        &["path"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        settings.only(&["path"])?;
        let path = settings.text("path")?.to_string();
        Ok(Arc::new(MarkdownFile { path }))
    }
}

impl Destination for MarkdownFile {
    fn table(&self) -> &str {
        &self.path
    }

    fn target(&self) -> String {
        format!("markdown {}", self.path)
    }

    /// pqflow refuses a path that the project reads or writes itself.
    fn file(&self) -> Option<&str> {
        Some(&self.path)
    }

    /// A text file has no rows to update, so it is written whole, also when `changed` is known.
    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            let names: Vec<_> = rows
                .all
                .schema()
                .fields()
                .iter()
                .map(|f| cell(f.name()))
                .collect();
            let batches = rows.all.collect().await?;
            let mut text = format!("{}\n{}\n", line(&names), line(&vec!["---"; names.len()]));
            let mut count = 0;
            for batch in &batches {
                for row in 0..batch.num_rows() {
                    let values = batch.columns().iter();
                    let values = values.map(|v| Ok(cell(&array_value_to_string(v, row)?)));
                    text.push_str(&line(&values.collect::<Result<Vec<_>>>()?));
                    text.push('\n');
                    count += 1;
                }
            }
            // Readers have the old file until the new one is complete, and keep it when
            // anything above fails.
            let path = rows.project.join(&self.path);
            let new = path.with_extension("md.new");
            let writing = || format!("writing {}", path.display());
            tokio::fs::write(&new, text).await.with_context(writing)?;
            tokio::fs::rename(&new, &path).await.with_context(writing)?;
            Ok(Written {
                rows: count,
                replaced: true,
            })
        })
    }
}

fn line(cells: &[impl AsRef<str>]) -> String {
    let cells: Vec<_> = cells.iter().map(AsRef::as_ref).collect();
    format!("| {} |", cells.join(" | "))
}

/// A `|` would end the cell, and a new line the table.
fn cell(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace(['\n', '\r'], " ")
}
