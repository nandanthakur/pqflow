//! `pqflow run --keep-going`: what has failed, and what that keeps from being built.
//!
//! Without it the first failure is the last thing that a run starts. With it only the models
//! that read a source or a model that failed, through others too, aren't built. They keep the
//! output of the run before, so nothing is made from half of the new rows.

use crate::project::dag::Model;
use crate::util::errors::{kind_of, ErrorKind};
use anyhow::{anyhow, Error};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Failures<'a> {
    /// The sources that could not be opened, and why.
    sources: BTreeMap<String, Down>,
    /// The models that failed, with their errors, in the order they did.
    failed: Vec<(&'a str, Down)>,
    /// The models that are not built because of one of those, with the kind of its error.
    left_out: Vec<(&'a str, ErrorKind)>,
}

/// An error that more than one model can end with.
struct Down {
    kind: ErrorKind,
    text: String,
}

impl Down {
    fn new(e: &Error) -> Self {
        Self {
            kind: kind_of(e).unwrap_or(ErrorKind::Other),
            text: format!("{e:#}"),
        }
    }

    fn error(&self) -> Error {
        self.kind.error(anyhow!("{}", self.text))
    }
}

impl<'a> Failures<'a> {
    pub(super) fn add_source(&mut self, name: &str, e: &Error) {
        self.sources.insert(name.to_string(), Down::new(e));
    }

    pub(super) fn add_model(&mut self, model: &'a Model, e: &Error) {
        self.failed.push((&model.name, Down::new(e)));
    }

    /// Whether the source `name` could not be opened.
    pub(super) fn has_source(&self, name: &str) -> bool {
        self.sources.contains_key(name)
    }

    /// The error of the first source that `model` names and that could not be opened.
    pub(super) fn of_source(&self, model: &Model) -> Option<Error> {
        let mut sources = model.sources.iter();
        sources
            .find_map(|name| self.sources.get(name))
            .map(Down::error)
    }

    /// Why `model` can't be built, if it reads a model that wasn't, and the kind of the error
    /// behind that. It then counts as one too.
    pub(super) fn leaves_out(&mut self, model: &'a Model) -> Option<(String, ErrorKind)> {
        let (why, kind) = model.deps.iter().find_map(|dep| {
            let failed = self.failed.iter().find(|(name, _)| name == dep);
            if let Some((_, down)) = failed {
                return Some((format!("reads '{dep}', which failed"), down.kind));
            }
            let (_, kind) = self.left_out.iter().find(|(name, _)| name == dep)?;
            Some((format!("reads '{dep}', which was not built"), *kind))
        })?;
        self.left_out.push((&model.name, kind));
        Some((why, kind))
    }

    /// The error that the run ends with.
    pub(super) fn error(&self) -> Option<Error> {
        let (_, first) = self.failed.first()?;
        let models = |n: usize| if n == 1 { "model" } else { "models" };
        let mut text = format!("{} {} failed", self.failed.len(), models(self.failed.len()));
        if !self.left_out.is_empty() {
            let left_out: Vec<&str> = self.left_out.iter().map(|(name, _)| *name).collect();
            let left_out = left_out.join(", ");
            text += &format!("; not built because of that: {left_out}");
        }
        for (name, down) in &self.failed {
            text += &format!("\n{name}: {}", down.text);
        }
        Some(first.kind.error(anyhow!(text)))
    }
}
