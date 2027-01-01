//! A model starts when what it reads is done, and not when all that come before it are. The
//! slow model of these tests waits, while it is built, for something that happens elsewhere in
//! the run; in a run that goes stage by stage it would wait for ever.

use crate::common::TempProject;
use anyhow::Result;
use pqflow::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
use pqflow::datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use pqflow::datafusion::arrow::datatypes::SchemaRef;
use pqflow::datafusion::catalog::{Session, TableProvider};
use pqflow::datafusion::datasource::{MemTable, TableType};
use pqflow::datafusion::logical_expr::Expr;
use pqflow::datafusion::physical_plan::ExecutionPlan;
use pqflow::event::Event;
use pqflow::{Project, RunOptions, RunReport};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

/// `{ type = "gate" }`: one row, which is read when the gate opens.
#[derive(Clone, Debug)]
struct Gate(Arc<Semaphore>);

#[derive(Debug)]
struct GateTable {
    rows: MemTable,
    gate: Gate,
}

impl SourceType for Gate {
    fn name(&self) -> &str {
        "gate"
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        settings.only(&[])?;
        Ok(Arc::new(self.clone()))
    }
}

impl Source for Gate {
    fn open<'a>(&'a self, _: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            let ids: ArrayRef = Arc::new(Int64Array::from_iter_values([1]));
            let rows = RecordBatch::try_from_iter([("id", ids)])?;
            let table = GateTable {
                rows: MemTable::try_new(rows.schema(), vec![vec![rows]])?,
                gate: self.clone(),
            };
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        })
    }

    fn place(&self) -> Place {
        Place::Table("gate".to_string())
    }
}

type Plan = pqflow::datafusion::error::Result<Arc<dyn ExecutionPlan>>;

impl TableProvider for GateTable {
    fn schema(&self) -> SchemaRef {
        self.rows.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // Written out as `#[async_trait]` expands it: that crate is not a dependency.
    fn scan<'a, 'b, 'c, 'd, 'async_trait>(
        &'a self,
        state: &'b dyn Session,
        projection: Option<&'c [usize]>,
        filters: &'d [Expr],
        limit: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Plan> + Send + 'async_trait>>
    where
        'a: 'async_trait,
        'b: 'async_trait,
        'c: 'async_trait,
        'd: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            // Opens once, for all that wait and all that come later.
            drop(self.gate.0.acquire().await);
            self.rows.scan(state, projection, filters, limit).await
        })
    }
}

/// What is told of a run, one line for each event of a model or a test.
type Log = Arc<Mutex<Vec<String>>>;

struct Run {
    dir: TempProject,
    log: Log,
    gate: Gate,
}

impl Run {
    /// `slow` reads the gate, `quick` and what reads it don't, and `both` reads all.
    fn new(toml: &str) -> Self {
        let dir = TempProject::new();
        dir.write(
            "pqflow.toml",
            &format!("output_dir = \"out\"\n[sources]\nheld = {{ type = \"gate\" }}\n{toml}"),
        );
        for (name, sql) in [
            ("slow", "SELECT id FROM held"),
            ("quick", "SELECT 1 AS id"),
            ("after_quick", "SELECT id FROM quick"),
            (
                "both",
                "SELECT s.id FROM slow s JOIN after_quick q ON s.id = q.id",
            ),
        ] {
            dir.write(&format!("models/{name}.sql"), sql);
        }
        Self {
            dir,
            log: Log::default(),
            gate: Gate(Arc::new(Semaphore::new(0))),
        }
    }

    /// Run with the gate opened by the event whose line starts with `opens`.
    async fn run(
        &self,
        opens: &'static str,
        options: RunOptions,
    ) -> Result<RunReport, (RunReport, String)> {
        let (log, gate) = (self.log.clone(), self.gate.clone());
        let project = Project::loader(self.dir.path())
            .source_type(self.gate.clone())
            .on_event(move |event| {
                let Some(line) = line(&event) else {
                    return;
                };
                if line.starts_with(opens) {
                    gate.0.close();
                }
                log.lock().unwrap().push(line);
            })
            .load()
            .unwrap();
        let run = project.run(&options);
        let ended = tokio::time::timeout(Duration::from_secs(60), run).await;
        let ended = ended.unwrap_or_else(|_| panic!("stuck after {:?}", self.log()));
        ended.map_err(|e| {
            let error = format!("{:#}", e.error);
            (*e.report, error)
        })
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    fn place(&self, line: &str) -> usize {
        let log = self.log();
        let found = log.iter().position(|l| l.starts_with(line));
        found.unwrap_or_else(|| panic!("no {line} in {log:?}"))
    }
}

fn line(event: &Event) -> Option<String> {
    Some(match event {
        Event::Building { model, .. } => format!("building {model}"),
        Event::Built(stats) => format!("built {}", stats.name),
        Event::Published { model, .. } => format!("published {model}"),
        Event::NotBuilt { model, .. } => format!("not built {model}"),
        Event::ModelFailed { model, .. } => format!("failed {model}"),
        Event::Tested { result, .. } => format!("tested {}", result.name),
        _ => return None,
    })
}

fn jobs(jobs: usize) -> RunOptions {
    let mut options = RunOptions::default();
    options.jobs = jobs;
    options
}

fn tested(jobs: usize) -> RunOptions {
    let mut options = self::jobs(jobs);
    options.test = true;
    options
}

#[tokio::test]
async fn a_model_does_not_wait_for_one_it_does_not_read() {
    let run = Run::new("");
    run.run("built after_quick", jobs(2)).await.unwrap();
    assert!(run.place("built after_quick") < run.place("built slow"));
    assert!(run.place("built slow") < run.place("building both"));
    assert_eq!(run.log().len(), 8);
}

#[tokio::test]
async fn the_summary_is_in_run_order_whatever_ended_first() {
    let run = Run::new("");
    let report = run.run("built after_quick", jobs(2)).await.unwrap();
    let names: Vec<_> = report.models.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(names, ["quick", "after_quick", "slow", "both"]);
}

#[tokio::test]
async fn one_job_runs_stage_after_stage() {
    let run = Run::new("");
    run.gate.0.close();
    run.run("nothing", jobs(1)).await.unwrap();
    let log = run.log();
    let started = log.iter().filter_map(|l| l.strip_prefix("building "));
    let started: Vec<_> = started.collect();
    assert_eq!(started, ["quick", "slow", "after_quick", "both"]);
}

#[tokio::test]
async fn a_test_runs_beside_a_build_and_before_what_reads_its_model() {
    let run = Run::new("[tests.quick]\nid = [\"unique\"]\n");
    run.run("built after_quick", tested(2)).await.unwrap();
    assert!(run.place("built quick") < run.place("tested"));
    assert!(run.place("tested") < run.place("building after_quick"));
    assert!(run.place("built after_quick") < run.place("built slow"));
}

#[tokio::test]
async fn a_failed_test_keeps_its_readers_from_being_built_beside_a_build() {
    let run = Run::new("[tests.quick]\nid = [{ accepted_values = [\"5\"] }]\n");
    let (_, error) = run
        .run("not built after_quick", tested(2))
        .await
        .unwrap_err();
    assert!(error.contains("1 of 1 tests failed"), "{error}");
    assert!(run.place("not built after_quick") < run.place("built slow"));
    assert!(run.place("built slow") < run.place("not built both"));
}

/// Its reader waits only for the tests that can run before `slow` is built.
#[tokio::test]
async fn a_test_that_reads_a_later_model_does_not_hold_up_an_earlier_one() {
    let run = Run::new("");
    std::fs::create_dir(run.dir.path().join("data_tests")).unwrap();
    run.dir.write(
        "data_tests/together.sql",
        "SELECT * FROM quick JOIN both ON quick.id = both.id WHERE quick.id > 0",
    );
    let (_, error) = run.run("built after_quick", tested(2)).await.unwrap_err();
    assert!(error.contains("1 of 1 tests failed"), "{error}");
    assert!(run.place("built both") < run.place("tested together"));
}

#[tokio::test]
async fn a_model_is_published_while_another_is_built() {
    let run = Run::new("[models.quick]\npublish = { type = \"file\", path = \"quick.csv\" }\n");
    run.run("published quick", jobs(2)).await.unwrap();
    assert!(run.place("published quick") < run.place("built slow"));
    assert!(run.dir.path().join("quick.csv").is_file());
}

#[tokio::test]
async fn after_a_failure_what_runs_ends_and_nothing_starts() {
    let run = Run::new("");
    run.dir
        .write("models/after_quick.sql", "SELECT no_such_column FROM quick");
    let (report, _) = run.run("failed after_quick", jobs(2)).await.unwrap_err();
    assert!(run.place("failed after_quick") < run.place("built slow"));
    let status: Vec<_> = report
        .models
        .iter()
        .map(|m| format!("{} {:?}", m.name, m.status))
        .collect();
    let expected = [
        "quick Built",
        "after_quick Failed",
        "slow Built",
        "both NotRun",
    ];
    assert_eq!(status, expected);

    // What was built is not built again.
    run.dir
        .write("models/after_quick.sql", "SELECT id FROM quick");
    let before = run.log().len();
    run.run("nothing", jobs(2)).await.unwrap();
    let log = run.log().split_off(before);
    assert!(!log.contains(&"building quick".to_string()), "{log:?}");
}

/// The state is saved after each result, so a run that is killed while `slow` is built
/// keeps the others.
#[tokio::test]
async fn a_run_that_is_killed_keeps_what_was_built_beside_a_slow_model() {
    let run = Run::new("");
    {
        let ended = async {
            let _ = run.run("nothing", jobs(2)).await;
        };
        let is_built = async {
            while !run.log().contains(&"built after_quick".to_string()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // The save comes right after the event.
            tokio::time::sleep(Duration::from_millis(300)).await;
        };
        tokio::select! {
            () = ended => panic!("the gate was open"),
            () = is_built => {}
        }
    }
    run.gate.0.close();
    run.log.lock().unwrap().clear();
    run.run("nothing", jobs(2)).await.unwrap();
    let log = run.log();
    assert_eq!(
        log,
        ["building slow", "built slow", "building both", "built both"]
    );
}
