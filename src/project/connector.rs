//! What a connector is: the traits that a type of source implements, and `Connectors`, the
//! types a project can name in `pqflow.toml`.
//!
//! A type (`SourceType`) reads its settings once, when the project is loaded, into the thing
//! itself (`Source`), so what is opened later needs no more checks. The types pqflow has are
//! in `connectors`, above this layer; `config` finds them in the `Connectors` it is given.
//!
//! Files are not connectors: how old they are, their formats and where they are matter to
//! `freshness`, `--watch`, skipping and clusters, which a type outside pqflow can't answer.

mod settings;

pub use settings::Settings;

use anyhow::{bail, Result};
use datafusion::catalog::TableProvider;
/// What `Source::open` returns: `Box::pin(async move { ... })`.
pub use futures::future::BoxFuture;
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

/// A type of source, for `{ type = "<name>", ... }` in `[sources]`.
pub trait SourceType: Send + Sync {
    /// The `type` that names it.
    fn name(&self) -> &str;

    /// The keys whose text may hold `${NAME}`, an environment variable. An error about one
    /// never quotes its text, as it may be a password; only `path` and `url` are quoted.
    fn variables(&self) -> &[&str] {
        &[]
    }

    /// The URL schemes of a `connection` that only this type reads. A file source whose path
    /// has one gets an error that names this type.
    fn schemes(&self) -> &[&str] {
        &[]
    }

    /// Check the settings of one source, without connecting to anything. pqflow adds the
    /// source's name to the error, which must not hold a secret.
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>>;
}

/// One source of a project.
pub trait Source: Send + Sync {
    /// Connect, and give the table that models read. pqflow opens only the sources that a
    /// command reads, and adds the source's name to the error, which must not hold a secret.
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>>;

    /// What it reads, for `pqflow catalog`. It must not hold a login.
    fn place(&self) -> Place;

    /// Whether `open` reads all the rows, such as from an API that has no queries. Then it is
    /// opened once in a command, however many models read it, and a command that only lists
    /// the tables leaves it out.
    fn reads_on_open(&self) -> bool {
        false
    }

    /// The local file it reads, relative to the project, so that no output can replace it.
    fn file(&self) -> Option<&str> {
        None
    }

    /// The text that the `target` of a destination has for this same table, so that no model
    /// can publish to what the project reads.
    fn target(&self) -> Option<String> {
        None
    }
}

/// What a source is opened with.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Opening<'a> {
    /// The name of the source in `pqflow.toml`.
    pub name: &'a str,
    /// The project's directory, which relative paths start from.
    pub project: &'a Path,
}

impl<'a> Opening<'a> {
    pub(crate) fn new(name: &'a str, project: &'a Path) -> Self {
        Self { name, project }
    }
}

/// What a source reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    /// A table, by its name.
    Table(String),
    /// An address.
    Url(String),
}

/// The types of source that a project can name.
#[derive(Clone, Default)]
pub struct Connectors {
    sources: Vec<Arc<dyn SourceType>>,
}

impl Connectors {
    /// With one more type of source. Messages list the types in the order they are added.
    pub fn with_source(mut self, kind: impl SourceType + 'static) -> Self {
        self.sources.push(Arc::new(kind));
        self
    }

    pub(crate) fn sources(&self) -> impl Iterator<Item = &dyn SourceType> {
        self.sources.iter().map(Arc::as_ref)
    }

    pub(crate) fn source(&self, name: &str) -> Option<&dyn SourceType> {
        self.sources().find(|t| t.name() == name)
    }

    /// Two types can't share a name: which one a project got would depend on their order.
    pub(crate) fn check(&self) -> Result<()> {
        let mut names = BTreeSet::new();
        for name in self.sources().map(SourceType::name) {
            if !names.insert(name) {
                bail!("two source types are named \"{name}\"");
            }
        }
        Ok(())
    }
}

impl fmt::Debug for Connectors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = self.sources().map(SourceType::name);
        f.debug_list().entries(names).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Named(&'static str);

    impl SourceType for Named {
        fn name(&self) -> &str {
            self.0
        }

        fn parse(&self, _: &Settings) -> Result<Arc<dyn Source>> {
            bail!("not read in these tests")
        }
    }

    #[test]
    fn two_types_cannot_share_a_name() {
        let types = Connectors::default()
            .with_source(Named("feed"))
            .with_source(Named("shop"));
        assert!(types.check().is_ok());
        assert_eq!(format!("{types:?}"), "[\"feed\", \"shop\"]");
        let error = types.with_source(Named("feed")).check().unwrap_err();
        assert_eq!(error.to_string(), "two source types are named \"feed\"");
    }
}
