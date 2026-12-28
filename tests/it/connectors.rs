//! A source and a destination of another crate: only public names, no `internals`.

use crate::common::TempProject;
use anyhow::{bail, ensure, Result};
use pqflow::connector::{
    BoxFuture, Destination, DestinationType, Opening, Place, Rows, Settings, Source, SourceType,
    Written,
};
use pqflow::datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use pqflow::datafusion::arrow::util::pretty::pretty_format_batches;
use pqflow::datafusion::catalog::TableProvider;
use pqflow::datafusion::datasource::MemTable;
use pqflow::{Loader, Project, RunOptions};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// `{ type = "count", token = "${NAME}", rows = 3 }`: the numbers from 1, read all at once.
#[derive(Clone, Default)]
struct Count {
    opened: Arc<AtomicUsize>,
}

struct CountTable {
    rows: i64,
    token: String,
    opened: Arc<AtomicUsize>,
}

impl SourceType for Count {
    fn name(&self) -> &str {
        "count"
    }

    fn variables(&self) -> &[&str] {
        &["token"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        settings.only(&["token", "rows"])?;
        let rows = settings.get("rows")?.unwrap_or(3);
        ensure!(rows > 0, "rows must be above zero");
        Ok(Arc::new(CountTable {
            rows,
            token: settings.text("token")?.to_string(),
            opened: self.opened.clone(),
        }))
    }
}

impl Source for CountTable {
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            self.opened.fetch_add(1, Ordering::SeqCst);
            ensure!(self.token == "right", "the service refused the login");
            ensure!(opening.project.is_dir() && !opening.name.is_empty());
            let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=self.rows));
            let rows = RecordBatch::try_from_iter([("id", ids)])?;
            let table = MemTable::try_new(rows.schema(), vec![vec![rows]])?;
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }

    fn place(&self) -> Place {
        Place::Table("numbers".to_string())
    }

    fn reads_on_open(&self) -> bool {
        true
    }
}

type Shelf = Arc<Mutex<BTreeMap<String, String>>>;

/// `publish = { type = "shelf", name = "..." }`: what was written, as text.
#[derive(Clone, Default)]
struct Shelves {
    shelf: Shelf,
    closed: bool,
}

struct ShelfTable {
    name: String,
    to: Shelves,
}

impl DestinationType for Shelves {
    fn name(&self) -> &str {
        "shelf"
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>> {
        settings.only(&["name"])?;
        Ok(Arc::new(ShelfTable {
            name: settings.text("name")?.to_string(),
            to: self.clone(),
        }))
    }
}

impl Destination for ShelfTable {
    fn table(&self) -> &str {
        &self.name
    }

    fn target(&self) -> String {
        format!("shelf {}", self.name)
    }

    fn check(&self) -> Result<()> {
        ensure!(!self.to.closed, "the shop is closed");
        Ok(())
    }

    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            if self.name == "broken" {
                bail!("the shelf fell down");
            }
            let replaced = rows.changed.is_none();
            let batches = rows.changed.unwrap_or(rows.all).collect().await?;
            let table = pretty_format_batches(&batches)?.to_string();
            let text = format!("{} by {:?}\n{table}", rows.model, rows.unique_key);
            self.to
                .shelf
                .lock()
                .unwrap()
                .insert(self.name.clone(), text);
            Ok(Written {
                rows: batches.iter().map(|b| b.num_rows() as u64).sum(),
                replaced,
            })
        })
    }
}

const TOKEN: &str = "token = \"${pqflow_no_such_token:-right}\"";

/// `a` and `b` read the source `n`.
fn project(source: &str, models: &str) -> TempProject {
    let p = TempProject::new();
    config(&p, source, models);
    p.write("models/a.sql", "SELECT id FROM n");
    p.write("models/b.sql", "SELECT id * 10 AS ten FROM n");
    p
}

fn config(p: &TempProject, source: &str, models: &str) {
    let text = format!("output_dir = \"out\"\n[sources]\nn = {{ {source} }}\n{models}");
    p.write("pqflow.toml", &text);
}

fn loader(p: &TempProject, count: &Count, shelves: &Shelves) -> Loader {
    Project::loader(p.path())
        .source_type(count.clone())
        .destination_type(shelves.clone())
}

fn load_error(source: &str, models: &str) -> String {
    let p = project(source, models);
    let loader = loader(&p, &Count::default(), &Shelves::default());
    format!("{:#}", loader.load().unwrap_err())
}

#[tokio::test]
async fn models_read_a_source_that_is_opened_once_in_a_command() {
    let p = project(&format!("type = \"count\", {TOKEN}, rows = 4"), "");
    let count = Count::default();
    let project = loader(&p, &count, &Shelves::default()).load().unwrap();
    assert_eq!(count.opened.load(Ordering::SeqCst), 0);

    let run = || async { project.run(&RunOptions::default()).await.unwrap() };
    let report = run().await;
    let rows: Vec<_> = report.models.iter().map(|m| m.rows).collect();
    assert_eq!(rows, [Some(4), Some(4)]);
    assert_eq!(count.opened.load(Ordering::SeqCst), 1);

    // What is behind it may have changed, so its models are never up to date.
    run().await;
    assert_eq!(count.opened.load(Ordering::SeqCst), 2);

    // Listing the tables doesn't read them.
    let tables = project.query("SHOW TABLES").await.unwrap();
    tables.collect().await.unwrap();
    assert_eq!(count.opened.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_catalog_shows_the_source_and_the_destination() {
    let models = "[models.a]\npublish = { type = \"shelf\", name = \"top\" }\n";
    let p = project(&format!("type = \"count\", {TOKEN}"), models);
    let count = Count::default();
    let loader = loader(&p, &count, &Shelves::default());
    let catalog = loader.load().unwrap().catalog().await.unwrap();
    // Its columns and the lineage are read in two sessions.
    assert_eq!(count.opened.load(Ordering::SeqCst), 1);
    let json = pqflow::catalog::to_json(&catalog).unwrap();
    assert!(!json.contains("right"), "{json}");
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let source = &json["sources"][0];
    assert_eq!(
        (&source["type"], &source["table"]),
        (&"count".into(), &"numbers".into())
    );
    assert_eq!(source["columns"][0]["name"], "id");
    let publish = serde_json::json!({"type": "shelf", "table": "top"});
    assert_eq!(json["models"][0]["settings"]["publish"], publish);
}

#[tokio::test]
async fn a_failed_open_names_the_source_once_for_every_model() {
    let p = project("type = \"count\", token = \"wrong\"", "");
    let count = Count::default();
    let project = loader(&p, &count, &Shelves::default()).load().unwrap();
    let failed = project.run(&RunOptions::default()).await.unwrap_err();
    let error = format!("{:#}", failed.error);
    assert!(
        error.contains("source 'n'") && error.contains("the service refused the login"),
        "{error}"
    );
    assert_eq!(count.opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_output_is_published_when_it_or_its_table_changes() {
    let publish = |name: &str| {
        format!("[models.keyed]\npublish = {{ type = \"shelf\", name = \"{name}\" }}\n")
    };
    let source = format!("type = \"count\", {TOKEN}");
    let p = project(&source, &publish("one"));
    p.write(
        "models/keyed.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
         -- pqflow: unique_key=id\nSELECT id FROM n",
    );
    let shelves = Shelves::default();
    let run = || async {
        let project = loader(&p, &Count::default(), &shelves).load().unwrap();
        project.run(&RunOptions::default()).await.unwrap();
        std::mem::take(&mut *shelves.shelf.lock().unwrap())
    };
    let first = run().await;
    assert!(first["one"].starts_with("keyed by [\"id\"]\n"), "{first:?}");
    assert!(first["one"].contains("| 1  |"), "{first:?}");

    // Only the new rows, and the one at the watermark, which may have been written again.
    config(&p, &format!("{source}, rows = 5"), &publish("one"));
    let second = run().await;
    assert!(second["one"].contains("| 5  |"), "{second:?}");
    assert!(!second["one"].contains("| 1  |"), "{second:?}");

    // Another table has none of them yet.
    config(&p, &format!("{source}, rows = 5"), &publish("two"));
    let third = run().await;
    assert!(third["two"].contains("| 1  |"), "{third:?}");
}

/// It never says `deletes()`, so it would keep the row if it got the changed ones only.
#[tokio::test]
async fn a_destination_that_cannot_delete_gets_all_rows_when_one_went_away() {
    let source = format!("type = \"count\", {TOKEN}");
    let p = project(
        &source,
        "[models.keyed]\npublish = { type = \"shelf\", name = \"one\" }\n",
    );
    let model = |from: u32| {
        format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=id\n\
             -- pqflow: unique_key=id\n-- pqflow: delete_missing=true\nSELECT id FROM n WHERE id >= {from}"
        )
    };
    let shelves = Shelves::default();
    for from in [1, 2] {
        p.write("models/keyed.sql", &model(from));
        let project = loader(&p, &Count::default(), &shelves).load().unwrap();
        project.run(&RunOptions::default()).await.unwrap();
    }
    let shelf = shelves.shelf.lock().unwrap();
    assert!(!shelf["one"].contains("| 1  |"), "{shelf:?}");
    assert!(shelf["one"].contains("| 2  |"), "{shelf:?}");
}

#[tokio::test]
async fn a_destination_that_is_not_ready_stops_the_run_before_it_builds() {
    let models = "[models.a]\npublish = { type = \"shelf\", name = \"top\" }\n";
    let p = project(&format!("type = \"count\", {TOKEN}"), models);
    let closed = Shelves {
        closed: true,
        ..Shelves::default()
    };
    let project = loader(&p, &Count::default(), &closed).load().unwrap();
    let failed = project.run(&RunOptions::default()).await.unwrap_err();
    assert_eq!(
        format!("{:#}", failed.error),
        "model 'a' can't be published to top: the shop is closed"
    );
    assert!(!p.path().join("out/a.parquet").exists());
}

#[tokio::test]
async fn a_failed_publish_names_the_model_and_keeps_its_output() {
    let models = "[models.a]\npublish = { type = \"shelf\", name = \"broken\" }\n";
    let p = project(&format!("type = \"count\", {TOKEN}"), models);
    let project = loader(&p, &Count::default(), &Shelves::default());
    let project = project.load().unwrap();
    let failed = project.run(&RunOptions::default()).await.unwrap_err();
    let error = format!("{:#}", failed.error);
    let expected = "publishing model 'a' to the table broken: the shelf fell down";
    assert!(error.contains(expected), "{error}");
    assert!(p.path().join("out/a.parquet").exists());
}

#[test]
fn a_mistake_in_the_settings_names_its_place() {
    let count = format!("type = \"count\", {TOKEN}");
    for (source, models, expected) in [
        ("type = \"count\"", "", "source 'n': a count source needs a token"),
        (
            "type = \"count\", token = \"t\", row = 1",
            "",
            "source 'n': \"row\" does not apply to a count source; it takes only type, token and rows",
        ),
        (
            "type = \"count\", token = \"t\", rows = 0",
            "",
            "source 'n': rows must be above zero",
        ),
        (
            "type = \"count\", token = \"${pqflow_no_such_token}\"",
            "",
            "source 'n' token uses ${pqflow_no_such_token}, which is not set",
        ),
        (
            "type = \"nope\"",
            "",
            "\"google_sheet\", \"http_api\" and \"count\"",
        ),
        (
            &count,
            "[models.a]\npublish = { type = \"shelf\" }\n",
            "model 'a': publish: a shelf destination needs a name",
        ),
        (
            &count,
            "[models.a]\npublish = { type = \"nope\" }\n",
            "model 'a': publish: type must be \"postgres\", \"mysql\", \"sqlite\", \"duckdb\", \"clickhouse\", \"mssql\", \"oracle\", \"adbc\", \"mongodb\", \"google_sheet\", \"file\", \"http\" or \"shelf\"",
        ),
        (
            &count,
            "[models.a]\npublish = { type = \"shelf\", name = \"x\" }\n\
             [models.b]\npublish = { type = \"shelf\", name = \"x\" }\n",
            "models 'a' and 'b' both publish to the table x",
        ),
    ] {
        let error = load_error(source, models);
        assert!(error.contains(expected), "{expected}\n{error}");
    }
}

#[test]
fn a_type_cannot_take_the_name_of_another() {
    struct Postgres;
    impl SourceType for Postgres {
        fn name(&self) -> &str {
            "postgres"
        }

        fn parse(&self, _: &Settings) -> Result<Arc<dyn Source>> {
            bail!("not reached")
        }
    }
    let p = project(&format!("type = \"count\", {TOKEN}"), "");
    let error = Project::loader(p.path()).source_type(Postgres).load();
    assert_eq!(
        error.unwrap_err().to_string(),
        "two source types are named \"postgres\""
    );
}
