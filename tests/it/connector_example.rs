//! `examples/connector.rs`, tested as an author tests a connector: `parse`, `open` and `write`
//! by themselves, and then in a project.

use crate::common::TempProject;
use pqflow::connector::{DestinationType, Opening, Place, Rows, Settings, SourceType};
use pqflow::datafusion::prelude::SessionContext;
use pqflow::{Project, RunOptions};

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
