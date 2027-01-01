//! What became of each model, test and compacted output: the entries of a results file
//! and of the reports that commands return.

use crate::util::errors::ErrorKind;
use serde::Serialize;
use std::time::Duration;

/// What a run did with one model it built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelStats {
    pub name: String,
    /// The path or URL of the output.
    pub location: String,
    /// Rows this run wrote.
    pub rows_written: u64,
    /// Rows in the output after an incremental append; `None` for a full build,
    /// where it equals `rows_written`.
    pub total_rows: Option<u64>,
    /// Bytes on disk, summed over every file for directory outputs.
    pub bytes: u64,
    pub elapsed: Duration,
    /// A view writes nothing; `location` is where a table would be written.
    pub view: bool,
    /// `(rewritten, total)` partitions of a lookback model's incremental run;
    /// `None` for every other run.
    pub partitions: Option<(u64, u64)>,
    /// `(checked, rewritten)` partitions of a `refresh` model's run; `None`
    /// for every other run.
    pub refresh: Option<(u64, u64)>,
    /// The SELECT ran on the cluster.
    pub cluster: bool,
}

/// A column of a model, and what it is made of.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TracedColumn {
    pub name: String,
    pub data_type: String,
    /// The table, a source or a model, and the column of each that it is made of. `None` when
    /// that can't be told, such as for a subquery in an expression.
    pub reads: Option<Vec<(String, String)>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelStatus {
    Built,
    Skipped,
    Failed,
    /// Built or skipped, and then one of its tests failed (`run --test`).
    TestsFailed,
    NotRun,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct ModelResult {
    pub name: String,
    pub status: ModelStatus,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    pub elapsed_ms: Option<u64>,
    pub error: Option<String>,
    /// Set whenever `error` is.
    pub error_kind: Option<ErrorKind>,
    /// What the run printed about a model it built, such as rows its old SQL wrote or
    /// why it was not published.
    pub warning: Option<String>,
    /// The rows of the model that are in quarantine. `None` without a check that puts them
    /// there, and when the run neither built nor skipped the model.
    pub quarantined: Option<u64>,
    /// Rows that an incremental run found but couldn't tell whether they are new, such as those
    /// without an `updated_at`. They are neither in the output nor in quarantine. `None` for a
    /// view and when the run didn't build the model.
    pub rows_left_out: Option<u64>,
    /// Why the run built the model, or was going to. Empty for a view and for a model that was
    /// up to date.
    pub why: Vec<String>,
}

impl ModelResult {
    pub fn not_run(name: &str) -> Self {
        ModelResult {
            name: name.to_string(),
            status: ModelStatus::NotRun,
            rows: None,
            bytes: None,
            elapsed_ms: None,
            error: None,
            error_kind: None,
            warning: None,
            quarantined: None,
            rows_left_out: None,
            why: Vec::new(),
        }
    }
}

/// What a run is going to do with a model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Action {
    Build,
    /// It is built if an incremental model that it reads gets new rows.
    Maybe,
    /// It is up to date.
    Skip,
    /// A view, which every run plans and none builds.
    View,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Build => "build",
            Action::Maybe => "maybe",
            Action::Skip => "skip",
            Action::View => "view",
        }
    }
}

/// What a run is going to do with one model, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Decision {
    pub model: String,
    pub action: Action,
    /// What is different from its last build, such as `its SQL has changed`. Empty for a view
    /// and for a model that is up to date.
    pub why: Vec<String>,
}

/// What a model that is gone from the project has left.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Leftover {
    /// The model it is of. `None` for a file that the run state doesn't know.
    pub model: Option<String>,
    pub what: LeftWhat,
    /// The path of a file or a folder below `output_dir`, or the name of a table.
    pub at: String,
    /// Why pqflow doesn't remove it, if it can't.
    pub kept: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LeftWhat {
    /// A file or a folder: an output, its snapshots or its rows in quarantine.
    File,
    /// What the model was published to: a table, or a file or an address elsewhere.
    Table,
}

impl LeftWhat {
    pub fn as_str(self) -> &'static str {
        match self {
            LeftWhat::File => "file",
            LeftWhat::Table => "table",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TestStatus {
    Passed,
    Failed,
    /// Only in `run --test`: a model it reads has not been built.
    NotRun,
}

impl TestStatus {
    pub fn from_passed(passed: bool) -> Self {
        if passed {
            TestStatus::Passed
        } else {
            TestStatus::Failed
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TestResult {
    pub kind: String,
    pub name: String,
    pub status: TestStatus,
    pub failing_rows: Option<u64>,
    pub error: Option<String>,
}

/// How many tests ended which way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TestCounts {
    pub passed: usize,
    /// Found rows, with the severity `warn`.
    pub warned: usize,
    pub failed: usize,
    /// Only in `run --test`: a model they read has not been built.
    pub not_run: usize,
}

impl TestCounts {
    /// Those that ran.
    pub fn ran(&self) -> usize {
        self.passed + self.warned + self.failed
    }
}

/// What `compact` did with one model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Compaction {
    Compacted {
        name: String,
        files_before: usize,
        files_after: usize,
        rows: u64,
    },
    /// Nothing was changed, and why.
    Skipped { name: String, reason: String },
}
