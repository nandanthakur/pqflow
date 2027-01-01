//! What commands return. One that can fail halfway returns `Failed`, which has the report of
//! what was done until then.

use crate::events::outcomes::{Action, Decision, Leftover, ModelResult, TestResult};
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

/// What a run would do. Its text is what `pqflow run --dry-run` prints: a line for each model,
/// such as `build  daily  its SQL has changed`, and a summary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunPlan {
    /// Every selected model, in run order.
    pub models: Vec<Decision>,
}

impl fmt::Display for RunPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let width = self.models.iter().map(|m| m.model.len()).max();
        let width = width.unwrap_or(0);
        for Decision { model, action, why } in &self.models {
            let why = match action {
                Action::Skip => "up to date".to_string(),
                Action::View => "planned by every run".to_string(),
                Action::Build | Action::Maybe => why.join("; "),
            };
            writeln!(f, "{:<5}  {model:<width$}  {why}", action.as_str())?;
        }
        let count = |action| self.models.iter().filter(|m| m.action == action).count();
        let counts = [
            (count(Action::Build), "to build"),
            (count(Action::Maybe), "maybe"),
            (count(Action::Skip), "up to date"),
            (count(Action::View), "planned as a view"),
        ];
        let counts = counts.iter().filter(|(n, _)| *n > 0);
        let counts: Vec<String> = counts.map(|(n, what)| format!("{n} {what}")).collect();
        let counts = match counts.is_empty() {
            true => "no models".to_string(),
            false => counts.join(", "),
        };
        write!(f, "dry run: {counts}; nothing was written")
    }
}

/// What models that are gone from the project have left. Its text is what `pqflow clean` prints:
/// a line for each, such as `old_report  file   old_report.parquet`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Leftovers {
    pub found: Vec<Leftover>,
}

impl Leftovers {
    /// Whether `pqflow clean --yes`, with `--tables` or without, would remove some of it.
    pub fn any_removable(&self) -> bool {
        self.found.iter().any(|left| left.kept.is_none())
    }
}

impl fmt::Display for Leftovers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = |left: &Leftover| left.model.clone().unwrap_or_else(|| "?".to_string());
        let width = self.found.iter().map(|left| name(left).len()).max();
        let width = width.unwrap_or(0);
        for left in &self.found {
            let what = left.what.as_str();
            write!(f, "{:<width$}  {what:<5}  {}", name(left), left.at)?;
            match &left.kept {
                Some(why) => writeln!(f, "  ({why})")?,
                None => writeln!(f)?,
            }
        }
        Ok(())
    }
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
