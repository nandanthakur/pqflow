//! What kind of failure an error is, for programs that decide what to do about it.
//!
//! The place that knows the reason attaches the kind (`of_kind`) and the error keeps its
//! text and its causes. The first kind attached stays, as it is the nearest to the cause: a
//! missing feature is still one when it is found while opening a source.

use datafusion::error::DataFusionError;
use serde::{Serialize, Serializer};
use std::error::Error as StdError;
use std::fmt;

/// Why a command failed, as far as pqflow knows. `pqflow::kind` finds it in an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// `pqflow.toml`, a file of the project or a variable is wrong.
    InvalidProject,
    /// The SQL of a model, a query or a test doesn't plan: a syntax error, an unknown column.
    Sql,
    /// A source is missing, didn't answer, or isn't in the form the project says.
    SourceUnavailable,
    /// The output directory or the run state couldn't be read or written, or another run
    /// wrote there meanwhile.
    Storage,
    /// Another command has the output directory: the error is a `LockHeld`.
    LockHeld,
    /// Everything ran, and a test failed.
    TestsFailed,
    /// This build of pqflow lacks the Cargo feature that the project needs.
    MissingFeature,
    /// The models are built, and one couldn't be written to its destination.
    Publish,
    /// Anything else, such as a failure while a model's rows are computed.
    Other,
}

/// An error with its kind. It reads like the error inside.
struct OfKind {
    kind: ErrorKind,
    error: anyhow::Error,
}

impl fmt::Display for OfKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

impl fmt::Debug for OfKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.error, f)
    }
}

impl StdError for OfKind {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.error.source()
    }
}

impl Serialize for ErrorKind {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl ErrorKind {
    /// Its name in the results file and in the events.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidProject => "invalid_project",
            Self::Sql => "sql",
            Self::SourceUnavailable => "source_unavailable",
            Self::Storage => "storage",
            Self::LockHeld => "lock_held",
            Self::TestsFailed => "tests_failed",
            Self::MissingFeature => "missing_feature",
            Self::Publish => "publish",
            Self::Other => "other",
        }
    }

    /// `error` with this kind, unless it has one.
    pub(crate) fn error(self, error: impl Into<anyhow::Error>) -> anyhow::Error {
        let error = error.into();
        match attached(&error) {
            Some(_) => error,
            None => OfKind { kind: self, error }.into(),
        }
    }
}

pub(crate) trait ResultExt<T> {
    /// Give an error `kind`, unless it has one.
    fn of_kind(self, kind: ErrorKind) -> anyhow::Result<T>;
}

impl<T, E: Into<anyhow::Error>> ResultExt<T> for Result<T, E> {
    fn of_kind(self, kind: ErrorKind) -> anyhow::Result<T> {
        self.map_err(|e| kind.error(e))
    }
}

fn attached(error: &anyhow::Error) -> Option<ErrorKind> {
    let mut chain = error.chain();
    chain.find_map(|cause| Some(cause.downcast_ref::<OfKind>()?.kind))
}

/// The kind attached to `error`, or `Sql` when DataFusion says that the SQL is wrong: it
/// checks types only when the rows are asked for.
pub(crate) fn kind_of(error: &anyhow::Error) -> Option<ErrorKind> {
    let planning = |cause: &(dyn StdError + 'static)| {
        let root = cause.downcast_ref::<DataFusionError>()?.find_root();
        matches!(
            root,
            DataFusionError::SQL(..) | DataFusionError::Plan(_) | DataFusionError::SchemaError(..)
        )
        .then_some(ErrorKind::Sql)
    };
    attached(error).or_else(|| causes(error).into_iter().find_map(planning))
}

/// A database hung up while its rows were read, so reading them again may help.
#[derive(Debug)]
pub(crate) struct ConnectionLost(pub(crate) String);

impl fmt::Display for ConnectionLost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for ConnectionLost {}

/// The lost connection behind `error`.
pub(crate) fn connection_lost(error: &anyhow::Error) -> Option<&ConnectionLost> {
    causes(error).into_iter().find_map(|cause| {
        match cause.downcast_ref::<DataFusionError>()?.find_root() {
            DataFusionError::External(e) => e.downcast_ref(),
            _ => None,
        }
    })
}

/// Every cause of `error`, outermost first. Unlike `error.chain()` it has the error that a
/// kind was attached to, so use it to look for a type.
pub(crate) fn causes(error: &anyhow::Error) -> Vec<&(dyn StdError + 'static)> {
    let mut causes = Vec::new();
    for cause in error.chain() {
        if let Some(inside) = cause.downcast_ref::<OfKind>() {
            causes.extend(self::causes(&inside.error));
            break;
        }
        causes.push(cause);
    }
    causes
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{anyhow, Context};

    fn plan_error() -> DataFusionError {
        DataFusionError::Plan("no such column".to_string())
    }

    #[test]
    fn a_kind_does_not_change_the_text_of_an_error() {
        let plain = || Err::<(), _>(plan_error()).context("planning model 'a'");
        let kinded = plain()
            .of_kind(ErrorKind::Sql)
            .context("running")
            .unwrap_err();
        let plain = plain().context("running").unwrap_err();
        assert_eq!(format!("{kinded:#}"), format!("{plain:#}"));
        assert_eq!(kinded.chain().count(), plain.chain().count());
    }

    #[test]
    fn the_kind_nearest_to_the_cause_stays() {
        let error = ErrorKind::MissingFeature.error(anyhow!("no support"));
        let error = ErrorKind::SourceUnavailable.error(error.context("source 'a'"));
        assert_eq!(kind_of(&error), Some(ErrorKind::MissingFeature));
        assert_eq!(format!("{error:#}"), "source 'a': no support");
    }

    #[test]
    fn an_error_that_datafusion_says_is_about_the_sql_needs_no_kind() {
        let error = anyhow::Error::from(plan_error()).context("writing model 'a'");
        assert_eq!(kind_of(&error), Some(ErrorKind::Sql));
        let read = ErrorKind::SourceUnavailable.error(plan_error());
        assert_eq!(kind_of(&read), Some(ErrorKind::SourceUnavailable));
        let failed = DataFusionError::Execution("divide by zero".to_string());
        assert_eq!(kind_of(&failed.into()), None);
        assert_eq!(kind_of(&anyhow!("Error during planning")), None);
    }

    #[test]
    fn the_causes_include_the_error_that_got_the_kind() {
        let error = ErrorKind::Sql.error(plan_error()).context("a model");
        let found = |causes: Vec<&(dyn StdError + 'static)>| {
            causes.iter().any(|c| c.is::<DataFusionError>())
        };
        assert!(!found(error.chain().collect()));
        assert!(found(causes(&error)));
        assert_eq!(causes(&error).len(), 2);
    }
}
