//! What commands return. One that can fail halfway returns `Failed`, which has the report of
//! what was done until then.

use crate::events::outcomes::{ModelResult, TestResult};
use crate::storage::lock::LockHeld;
use crate::util::errors::{causes, kind_of, ErrorKind};
use std::fmt;

/// What a run did.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct RunReport {
    /// Every selected model, in run order. Those the run did not get to are `NotRun`.
    pub models: Vec<ModelResult>,
    /// The tests, in the order they ran; `None` unless `RunOptions::test` was set.
    pub tests: Option<Vec<TestResult>>,
}

/// What the tests found.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct TestReport {
    /// A failed test with the severity `warn` is here as failed, but doesn't fail the command.
    pub tests: Vec<TestResult>,
}

/// Why a command failed, and its report until then. `?` turns it into an `anyhow::Error`.
#[derive(Debug)]
pub struct Failed<R> {
    /// The command's own error.
    pub error: anyhow::Error,
    pub report: Box<R>,
}

impl<R> Failed<R> {
    /// What kind of failure it is.
    pub fn kind(&self) -> ErrorKind {
        kind(&self.error)
    }
}

/// What kind of failure `error`, which a method of `Project` or `Loader` returned, is. It
/// comes from the place that failed, never from the text.
///
/// ```no_run
/// # fn example() {
/// if let Err(error) = pqflow::Project::load("path/to/project") {
///     if pqflow::kind(&error) == pqflow::ErrorKind::InvalidProject {
///         // Tell the author.
///     }
/// }
/// # }
/// ```
pub fn kind(error: &anyhow::Error) -> ErrorKind {
    if let Some(failed) = error.downcast_ref::<Failed<RunReport>>() {
        return failed.kind();
    }
    if let Some(failed) = error.downcast_ref::<Failed<TestReport>>() {
        return failed.kind();
    }
    if causes(error).iter().any(|cause| cause.is::<LockHeld>()) {
        return ErrorKind::LockHeld;
    }
    kind_of(error).unwrap_or(ErrorKind::Other)
}

impl<R> fmt::Display for Failed<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

impl<R: fmt::Debug> std::error::Error for Failed<R> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

/// `result`, with `report` if it is an error.
pub(crate) fn reported<R>(result: anyhow::Result<()>, report: R) -> Result<R, Failed<R>> {
    match result {
        Ok(()) => Ok(report),
        Err(error) => Err(Failed {
            error,
            report: Box::new(report),
        }),
    }
}
