//! What a connector is: the traits that a type of source or destination implements, and
//! `Connectors`, the types a project can name in `pqflow.toml`.
//!
//! A type (`SourceType`, `DestinationType`) reads its settings once, when the project is
//! loaded, into the thing itself (`Source`, `Destination`), so what is opened or written later
//! needs no more checks. The types pqflow has are
//! in `connectors`, above this layer; `config` finds them in the `Connectors` it is given.
//!
//! Files are not connectors: how old they are, their formats and where they are matter to
//! `--watch`, skipping and clusters, which a type outside pqflow can't answer.

mod settings;

pub use settings::Settings;

use anyhow::{bail, Result};
use datafusion::catalog::TableProvider;
use datafusion::prelude::DataFrame;
/// What `Source::open` returns: `Box::pin(async move { ... })`.
pub use futures::future::BoxFuture;
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

/// Why a connector of pqflow refuses `freshness = "24h"`, which is for files.
pub(crate) const FRESHNESS_NEEDS_COLUMN: &str = "freshness needs a column here, as there is no \
     file whose age it could check: { column = \"updated_at\", within = \"24h\" }";

/// A type of source, for `{ type = "<name>", ... }` in `[sources]`.
pub trait SourceType: Send + Sync {
    /// The `type` that names it.
    fn name(&self) -> &str;

    /// The keys whose text may hold `${NAME}`, an environment variable. A key with a table has
    /// them in the texts of the table. An error about one never quotes its text, as it may be a
    /// password; only `path` is quoted.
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
    /// command reads, several of them at the same time, and adds the source's name to the
    /// error, which must not hold a secret.
    fn open<'a>(&'a self, opening: Opening<'a>) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>>;

    /// What it reads, for `pqflow catalog`. It must not hold a login.
    fn place(&self) -> Place;

    /// Whether `open` reads all the rows, such as from an API that has no queries. Then it is
    /// opened once in a command, however many models read it, and a command that only lists
    /// the tables leaves it out.
    fn reads_on_open(&self) -> bool {
        false
    }

    /// The name of another source of the project whose rows this one needs. Then pqflow calls
    /// `open_with` in place of `open`.
    fn reads_source(&self) -> Option<&str> {
        None
    }

    /// The column of this source whose values are read once: those that the output of a model has
    /// already aren't read again when the model adds rows. pqflow then refuses a model that
    /// doesn't only add rows.
    fn keeps(&self) -> Option<&str> {
        None
    }

    /// Next to `keeps`, the column of this source that says when a value changed. Then an output has
    /// a value only together with what this column says, and a value with another one is read again.
    fn keeps_until(&self) -> Option<&str> {
        None
    }

    /// As `open`, with the rows of the source that `reads_source` names.
    fn open_with<'a>(
        &'a self,
        opening: Opening<'a>,
        _rows: &'a DataFrame,
    ) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        self.open(opening)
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
    /// For the tests of a source: the name it has in a project, and a folder that relative paths
    /// start from.
    pub fn new(name: &'a str, project: &'a Path) -> Self {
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

/// A type of destination, for `publish = { type = "<name>", ... }` of a model.
pub trait DestinationType: Send + Sync {
    /// The `type` that names it.
    fn name(&self) -> &str;

    /// As `SourceType::variables`.
    fn variables(&self) -> &[&str] {
        &[]
    }

    /// Check the settings of one model's `publish`, without connecting to anything. pqflow
    /// adds the model's name to the error, which must not hold a secret.
    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Destination>>;
}

/// Where one model is published: a table that a run copies the model's output into.
pub trait Destination: Send + Sync {
    /// The name of the table, as pqflow prints it. It must not hold a login.
    fn table(&self) -> &str;

    /// A text that is the same for the same table, whoever logs in, and differs for any other:
    /// start it with the name of the type. Two models can't have the same one. The run state
    /// keeps a hash of it, and another text publishes the model again.
    fn target(&self) -> String;

    /// The one file it writes, or the folder that it has for itself: a path relative to the
    /// project, or in a bucket as `s3://...`.
    /// pqflow then refuses a path that the project needs, such as a source or an output.
    fn file(&self) -> Option<&str> {
        None
    }

    /// A local file that nothing else in the process may have open while it is written, relative
    /// to the project. pqflow then refuses a source that reads it.
    fn alone_in(&self) -> Option<&str> {
        None
    }

    /// Whether `write` deletes the rows in `Rows::deleted`. One that doesn't is given every row,
    /// and no `changed`, by a model that removes rows; otherwise it would keep them.
    fn deletes(&self) -> bool {
        false
    }

    /// Whether rows that an earlier `write` sent stay there, whatever this one does. pqflow then
    /// refuses a model that has to erase rows for good.
    fn keeps_old_rows(&self) -> bool {
        false
    }

    /// Where the keys of deleted rows go, if a write that fails can leave some of its rows there: a
    /// text like `target`, which no other model may have either. It needs a `unique_key`, and
    /// `deletes` has to say yes. pqflow then remembers every key that the destination may have,
    /// and `Rows::deleted` has those that the output doesn't, also when all rows are written. The
    /// same key can be there again after a failure.
    fn deletes_apart(&self) -> Option<String> {
        None
    }

    /// Whether the settings ask for `Rows::appended`. pqflow then refuses a model that doesn't only
    /// append, as it never has any.
    fn only_new(&self) -> bool {
        false
    }

    /// Whether a run can publish at all; an error stops it before anything is built.
    fn check(&self) -> Result<()> {
        Ok(())
    }

    /// Write the rows of one output. Readers of the table must see the old rows until all the
    /// new ones are there, and a failure must leave the old ones: the next run tries again.
    /// The one exception is `http`, whose server decides both; its docs say so.
    /// pqflow adds the model and the table to the error, which must not hold a secret.
    fn write<'a>(&'a self, rows: Rows<'a>) -> BoxFuture<'a, Result<Written>>;

    /// The `target` that `table` has, another table of the same database. `None` if the type can't
    /// drop tables; `pqflow clean` then only says what a model that is gone has left.
    fn target_of(&self, _table: &str) -> Option<String> {
        None
    }

    /// Drop `table`, another table of the same database, which `model` was published to before it
    /// was removed from the project. Returns whether it was there. Fails, and leaves it, if it
    /// isn't the table of `model`. `project` is as in `Rows`. The error must not hold a secret.
    fn drop_table<'a>(
        &'a self,
        _project: &'a Path,
        _table: &'a str,
        _model: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { bail!("this type of destination can't drop a table") })
    }

    /// A text that is the same for all tables that one `write_together` can write, such as those
    /// of one database and login, for models with the same `together`. It must not hold a
    /// secret. `None` if the type can't write several tables in one step.
    fn transaction(&self) -> Option<String> {
        None
    }

    /// As `write`, for several tables: readers see the new rows of all of them or the old ones of
    /// all, and a failure leaves every table as it was. Each has the name that `table` gives,
    /// and the same `transaction` as this one. Returns what was written in the same order.
    fn write_together<'a>(
        &'a self,
        _tables: Vec<(&'a str, Rows<'a>)>,
    ) -> BoxFuture<'a, Result<Vec<Written>>> {
        Box::pin(async { bail!("it can't write several tables in one step") })
    }
}

/// What a destination is given to write.
#[non_exhaustive]
pub struct Rows<'a> {
    /// The project's directory, which relative paths start from.
    pub project: &'a Path,
    /// The model whose table it is: after `pqflow rename` the name that the model had first.
    pub model: &'a str,
    /// The columns that identify a row; empty when the model sets none.
    pub unique_key: &'a [String],
    /// Names the output that the rows are from: the same when a run publishes that output again,
    /// and another after every build, also of the same rows. `None` for a view, which has none.
    pub version: Option<&'a str>,
    /// Every row of the output.
    pub all: DataFrame,
    /// Only the rows that were added or changed since the output that the table holds. `None`
    /// when that isn't known, and the whole table must be replaced.
    pub changed: Option<DataFrame>,
    /// Only the rows that were added since the output that the table holds, of a model without a
    /// `unique_key` that never changes a row: insert them, as none is in the table. `None` when
    /// that isn't known. Not in `changed`, whose rows are updated by a key; a destination that
    /// doesn't look here writes `all`.
    pub appended: Option<DataFrame>,
    /// With `changed`, the keys of the rows that went away since the output that the table holds:
    /// a row of each, with the columns of `unique_key` in that order. Delete those rows. None of
    /// the keys is in `changed`. Only for a destination whose `deletes()` says so. One with
    /// `deletes_apart()` gets them together with `all` too.
    pub deleted: Option<DataFrame>,
    /// Whether the model has `erase_when`. A run that erased a key gives no `changed`, and nor does
    /// the one after it if this one fails.
    pub(crate) can_erase: bool,
}

impl<'a> Rows<'a> {
    /// For the tests of a destination: all the rows of an output that is published for the first
    /// time. Set the other fields for any other case.
    pub fn new(project: &'a Path, model: &'a str, all: DataFrame) -> Self {
        Self {
            project,
            model,
            unique_key: &[],
            version: None,
            all,
            changed: None,
            appended: None,
            deleted: None,
            can_erase: false,
        }
    }
}

/// What a destination wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub rows: u64,
    /// The whole table was replaced, not only the changed rows updated.
    pub replaced: bool,
}

/// The types of source and destination that a project can name.
#[derive(Clone, Default)]
pub struct Connectors {
    sources: Vec<Arc<dyn SourceType>>,
    destinations: Vec<Arc<dyn DestinationType>>,
}

impl Connectors {
    /// With one more type of source. Messages list the types in the order they are added.
    pub fn with_source(mut self, kind: impl SourceType + 'static) -> Self {
        self.sources.push(Arc::new(kind));
        self
    }

    pub fn sources(&self) -> impl Iterator<Item = &dyn SourceType> {
        self.sources.iter().map(Arc::as_ref)
    }

    pub(crate) fn source(&self, name: &str) -> Option<&dyn SourceType> {
        self.sources().find(|t| t.name() == name)
    }

    /// With one more type of destination.
    pub fn with_destination(mut self, kind: impl DestinationType + 'static) -> Self {
        self.destinations.push(Arc::new(kind));
        self
    }

    pub fn destinations(&self) -> impl Iterator<Item = &dyn DestinationType> {
        self.destinations.iter().map(Arc::as_ref)
    }

    pub(crate) fn destination(&self, name: &str) -> Option<&dyn DestinationType> {
        self.destinations().find(|t| t.name() == name)
    }

    /// Two types can't share a name: which one a project got would depend on their order.
    pub(crate) fn check(&self) -> Result<()> {
        if let Some(name) = repeated(self.sources().map(SourceType::name)) {
            bail!("two source types are named \"{name}\"");
        }
        if let Some(name) = repeated(self.destinations().map(DestinationType::name)) {
            bail!("two destination types are named \"{name}\"");
        }
        Ok(())
    }
}

fn repeated<'a>(mut names: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    let mut seen = BTreeSet::new();
    names.find(|name| !seen.insert(*name))
}

/// `"a", "b" <word> "c"`.
pub(crate) fn quoted_list<'a>(names: impl Iterator<Item = &'a str>, word: &str) -> String {
    let mut names: Vec<String> = names.map(|name| format!("\"{name}\"")).collect();
    let last = names.pop().unwrap_or_default();
    match names.is_empty() {
        true => last,
        false => format!("{} {word} {last}", names.join(", ")),
    }
}

impl fmt::Debug for Connectors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sources: Vec<&str> = self.sources().map(SourceType::name).collect();
        let destinations = self.destinations().map(DestinationType::name);
        f.debug_struct("Connectors")
            .field("sources", &sources)
            .field("destinations", &destinations.collect::<Vec<_>>())
            .finish()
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
        assert_eq!(
            format!("{types:?}"),
            "Connectors { sources: [\"feed\", \"shop\"], destinations: [] }"
        );
        let error = types.with_source(Named("feed")).check().unwrap_err();
        assert_eq!(error.to_string(), "two source types are named \"feed\"");
    }
}
