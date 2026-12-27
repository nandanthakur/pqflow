//! `examples/connector.rs`, tested as an author tests a connector: `parse`, `open` and `write`
//! by themselves, and then in a project.

use crate::common::TempProject;
use anyhow::Context;
use pqflow::connector::{
    testing, BoxFuture, Destination, DestinationType, Opening, Place, Rows, Settings, SourceType,
    Written,
};
use pqflow::datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use pqflow::datafusion::prelude::SessionContext;
use pqflow::{Project, RunOptions};
use std::sync::Arc;

#[allow(dead_code)]
#[path = "../../examples/connector.rs"]
mod connector;
use connector::{with_connectors, Folder, Markdown};

fn settings(text: &str) -> Settings {
    Settings::from_toml("a test", text).unwrap()
}

#[test]
fn settings_can_be_made_from_text() {
    let source = Folder.parse(&settings("type = \"folder\"\npath = \"inbox\""));
    assert_eq!(source.unwrap().place(), Place::Table("inbox".to_string()));
    let error = |text| Folder.parse(&settings(text)).err().unwrap().to_string();
    assert_eq!(error(""), "a test needs a path");
    assert!(error("path = \"a\"\npaht = 1").contains("\"paht\" does not apply to a test"));
    // It may have a password.
    let error = Settings::from_toml("a test", "path = \"hunter2").unwrap_err();
    assert!(!format!("{error:#}").contains("hunter2"), "{error:#}");
}

#[tokio::test]
async fn a_source_can_be_opened_without_a_project() {
    let p = TempProject::new();
    p.write("b.txt", "12345");
    p.write("a.txt", "");
    let source = Folder.parse(&settings("path = \".\"")).unwrap();
    let table = source.open(Opening::new("files", p.path())).await.unwrap();
    let ctx = SessionContext::new();
    let rows = ctx.read_table(table).unwrap().collect().await.unwrap();
    let rows = pqflow::datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap();
    let expected = "\
+-------+-------+
| name  | bytes |
+-------+-------+
| a.txt | 0     |
| b.txt | 5     |
+-------+-------+";
    assert_eq!(rows.to_string(), expected);
}

#[tokio::test]
async fn a_destination_can_be_written_without_a_project() {
    let p = &TempProject::new();
    let destination = Markdown.parse(&settings("path = \"out.md\"")).unwrap();
    let ctx = SessionContext::new();
    let rows = |sql: &'static str| {
        let ctx = &ctx;
        async move { Rows::new(p.path(), "m", ctx.sql(sql).await.unwrap()) }
    };
    let first = rows("SELECT 'a|b' AS \"odd | name\", 1 AS n").await;
    assert_eq!((&first.version, &first.unique_key.len()), (&None, &0));
    let written = destination.write(first).await.unwrap();
    assert_eq!((written.rows, written.replaced), (1, true));
    let text = || std::fs::read_to_string(p.path().join("out.md")).unwrap();
    let old = "| odd \\| name | n |\n| --- | --- |\n| a\\|b | 1 |\n";
    assert_eq!(text(), old);

    let failing = rows("SELECT CAST(x AS INT) AS n FROM (VALUES ('1'), ('x')) AS t(x)").await;
    destination.write(failing).await.unwrap_err();
    assert_eq!(text(), old);
}

#[tokio::test]
async fn both_work_in_a_project() {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("inbox")).unwrap();
    p.write("inbox/large.csv", "0123456789");
    p.write("inbox/small.csv", "0");
    p.write(
        "pqflow.toml",
        "[sources]\ninbox = { type = \"folder\", path = \"inbox\" }\n\
         [models.large_files]\npublish = { type = \"markdown\", path = \"large.md\" }\n",
    );
    p.write(
        "models/large_files.sql",
        "SELECT name FROM inbox WHERE bytes > 5",
    );
    let project = with_connectors(Project::loader(p.path())).load().unwrap();
    project.run(&RunOptions::default()).await.unwrap();
    let text = std::fs::read_to_string(p.path().join("large.md")).unwrap();
    assert_eq!(text, "| name |\n| --- |\n| large.csv |\n");
}

#[tokio::test]
async fn the_example_passes_the_checks() {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("inbox")).unwrap();
    for (name, text) in [("a.txt", "1"), ("b 'x'.txt", ""), ("c.txt", "12345")] {
        p.write(&format!("inbox/{name}"), text);
    }
    let source = Folder.parse(&settings("path = \"inbox\"")).unwrap();
    let rows = testing::source(&*source, p.path()).await.unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 3);

    let destination = Markdown.parse(&settings("path = \"out.md\"")).unwrap();
    let read = || async { read_table(&p.path().join("out.md")) };
    testing::destination(&*destination, p.path(), read)
        .await
        .unwrap();
}

/// The table in a Markdown file, with an empty cell as NULL.
fn read_table(path: &std::path::Path) -> anyhow::Result<Vec<RecordBatch>> {
    let text = std::fs::read_to_string(path)?.replace("\\|", "\u{1}");
    let mut lines = text.lines().map(|line| {
        let cells = line
            .trim_start_matches("| ")
            .trim_end_matches(" |")
            .split(" | ");
        let cells = cells.map(|cell| cell.trim().replace('\u{1}', "|"));
        cells.collect::<Vec<_>>()
    });
    let names = lines.next().context("no header")?;
    let rows: Vec<_> = lines.skip(1).collect();
    let columns = names.iter().enumerate().map(|(i, name)| {
        let cells = rows
            .iter()
            .map(|row| Some(row[i].as_str()).filter(|c| !c.is_empty()));
        let column: ArrayRef = Arc::new(cells.collect::<StringArray>());
        (name.as_str(), column, true)
    });
    Ok(vec![RecordBatch::try_from_iter_with_nullable(columns)?])
}

/// Each of these is a mistake that a connector can make.
#[tokio::test]
async fn the_checks_find_what_is_wrong() {
    let p = TempProject::new();
    let read = || async { read_table(&p.path().join("out.md")) };
    for (mistake, expected) in [
        (
            Mistake::Appends,
            "after writing the same rows again the table has",
        ),
        (
            Mistake::OnlyChanged,
            "after writing changed rows the table has",
        ),
        (
            Mistake::HalfWritten,
            "after writing rows that fail halfway the table has",
        ),
        (
            Mistake::Swallows,
            "writing rows that fail halfway gave no error",
        ),
    ] {
        let _ = std::fs::remove_file(p.path().join("out.md"));
        let wrong = Wrong {
            mistake,
            to: Markdown.parse(&settings("path = \"out.md\"")).unwrap(),
        };
        let error = testing::destination(&wrong, p.path(), read).await;
        let error = format!("{:#}", error.unwrap_err());
        assert!(error.contains(expected), "{mistake:?}: {error}");
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mistake {
    Appends,
    OnlyChanged,
    HalfWritten,
    Swallows,
}

struct Wrong {
    mistake: Mistake,
    to: Arc<dyn Destination>,
}

impl Destination for Wrong {
    fn table(&self) -> &str {
        self.to.table()
    }

    fn target(&self) -> String {
        self.to.target()
    }

    fn write<'a>(&'a self, mut rows: Rows<'a>) -> BoxFuture<'a, anyhow::Result<Written>> {
        Box::pin(async move {
            let path = rows.project.join(self.to.table());
            let old = std::fs::read_to_string(&path).unwrap_or_default();
            if let (Mistake::OnlyChanged, Some(changed)) = (self.mistake, rows.changed.take()) {
                rows.all = changed;
            }
            let written = self.to.write(rows).await;
            match (self.mistake, written) {
                (Mistake::Appends, written) => {
                    let new = std::fs::read_to_string(&path)?;
                    let new = new.lines().skip(if old.is_empty() { 0 } else { 2 });
                    let new: Vec<_> = new.collect();
                    std::fs::write(&path, format!("{old}{}\n", new.join("\n")))?;
                    written
                }
                (Mistake::HalfWritten, Err(e)) => {
                    std::fs::write(&path, old.lines().take(3).collect::<Vec<_>>().join("\n"))?;
                    Err(e)
                }
                (Mistake::Swallows, Err(_)) => Ok(Written {
                    rows: 0,
                    replaced: true,
                }),
                (_, written) => written,
            }
        })
    }
}
