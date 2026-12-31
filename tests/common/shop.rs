//! A project with one source and one model, whose bad rows go into quarantine.

use super::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use object_store::memory::InMemory;
use pqflow::internals::location::{use_store, Scheme};
use pqflow::internals::outcomes::ModelResult;
use pqflow::internals::remote_output::Stop;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, Work};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

/// A project with the source `src` and the model `m`.
pub struct Shop {
    pub project: TempProject,
    pub out: String,
}

impl Shop {
    pub fn new(out: &str, model: &str, config: &str) -> Self {
        let shop = Self {
            project: TempProject::new(),
            out: out.to_string(),
        };
        shop.model(model);
        shop.config(config);
        shop
    }

    pub fn local(model: &str, config: &str) -> Self {
        Self::new("out", model, config)
    }

    /// One with a local output, and one with a bucket of its own.
    pub fn both(model: &str, config: &str) -> [Self; 2] {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let bucket = format!("quarantine-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        use_store(Scheme::S3, &bucket, Arc::new(InMemory::new()));
        let remote = format!("s3://{bucket}/out");
        [
            Self::local(model, config),
            Self::new(&remote, model, config),
        ]
    }

    pub fn model(&self, sql: &str) {
        self.project.write("models/m.sql", sql);
    }

    pub fn config(&self, config: &str) {
        let text = format!(
            "output_dir = \"{}\"\n[sources]\nsrc = \"data/src.parquet\"\n{config}",
            self.out
        );
        self.project.write("pqflow.toml", &text);
    }

    /// Each row is `(id, amount, status, day)`.
    pub async fn source(&self, rows: &str) {
        self.source_of(&format!(
            "SELECT id, CAST(amount AS DOUBLE) AS amount, status, to_timestamp(day * 86400) AS ts \
             FROM (VALUES {rows}) AS v(id, amount, status, day)"
        ))
        .await;
    }

    pub async fn source_of(&self, sql: &str) {
        self.source_in_groups(sql, 1_000_000).await;
    }

    /// `sql` as a file with `rows` rows in each row group.
    pub async fn source_in_groups(&self, sql: &str, rows: u32) {
        let path = self.project.path().join("data/src.parquet");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);
        let copy = format!(
            "COPY ({sql}) TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' {rows})",
            path.display()
        );
        let ctx = SessionContext::new();
        ctx.sql(&copy).await.unwrap().collect().await.unwrap();
    }

    pub async fn recorded(
        &self,
        options: RunOptions<'_>,
    ) -> (Vec<ModelResult>, anyhow::Result<()>) {
        let loaded = load_project(self.project.path()).unwrap();
        let mut records = Vec::new();
        let work = Work::on(&loaded);
        let run = runner::run_recorded(&work, &options, &mut records, &mut Vec::new()).await;
        (records, run.map(drop))
    }

    pub async fn run_with(&self, options: RunOptions<'_>) -> anyhow::Result<()> {
        self.recorded(options).await.1
    }

    pub async fn run(&self) {
        self.run_with(RunOptions::default()).await.unwrap();
    }

    pub async fn error(&self) -> String {
        let e = self.run_with(RunOptions::default()).await.unwrap_err();
        format!("{e:#}")
    }

    /// Run until `stop`, as if the process died there.
    pub async fn crash(&self, stop: Stop) {
        let options = RunOptions {
            stop: Some(stop),
            ..RunOptions::default()
        };
        let error = format!("{:#}", self.run_with(options).await.unwrap_err());
        assert!(error.contains("stopped"), "{error}");
    }

    pub async fn try_query(&self, sql: &str) -> anyhow::Result<Vec<String>> {
        let loaded = load_project(self.project.path())?;
        let work = Work::on(&loaded);
        let batches = runner::query(&work, sql).await?.collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let cells = batch.columns().iter();
                let cells = cells.map(|c| array_value_to_string(c, row).unwrap());
                rows.push(cells.collect::<Vec<_>>().join("|"));
            }
        }
        Ok(rows)
    }

    pub async fn query(&self, sql: &str) -> Vec<String> {
        self.try_query(sql).await.unwrap()
    }

    pub async fn good(&self) -> Vec<String> {
        self.query("SELECT id FROM m ORDER BY id").await
    }

    /// `id|checks` of each row in quarantine.
    pub async fn bad(&self) -> Vec<String> {
        self.query("SELECT id, quarantine_checks FROM quarantine.m ORDER BY id")
            .await
    }

    pub fn loading_error(&self) -> String {
        format!("{:#}", load_project(self.project.path()).unwrap_err())
    }
}
