//! `--select`: which models a selector picks.
//!
//! A selector is a model, or a group: `tag:<tag>` for the setting `tags`, `path:<folder>` for
//! a folder below `models/`. `Selector` keeps the prefix in `name`, because programs build one
//! from its fields; only `Dag::group` knows what it means. A model with exactly that name
//! comes first, as a file can be called `tag:x.sql`.

use crate::project::dag::{Dag, Model};
use crate::project::files::MODELS;
use anyhow::{bail, Result};
use std::collections::BTreeSet;
use std::str::FromStr;

const TAG: &str = "tag:";
const PATH: &str = "path:";

/// A `--select` value: `name`, `name+` (and downstream), `+name` (and
/// upstream) or `+name+` (both). The name is a model, or a group of them: `tag:hourly`
/// or `path:staging`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selector {
    pub name: String,
    pub upstream: bool,
    pub downstream: bool,
}

impl FromStr for Selector {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let (upstream, rest) = match s.strip_prefix('+') {
            Some(rest) => (true, rest),
            None => (false, s),
        };
        let (downstream, name) = match rest.strip_suffix('+') {
            Some(name) => (true, name),
            None => (false, rest),
        };
        if name.is_empty() {
            bail!(
                "selector '{s}' names no model; use model, model+, +model or +model+, where \
                 model can also be tag:<tag> or path:<folder>"
            );
        }
        Ok(Self {
            name: name.to_string(),
            upstream,
            downstream,
        })
    }
}

impl Dag {
    /// The models a selector picks, by name.
    pub fn select(&self, selector: &Selector) -> Result<BTreeSet<String>> {
        let group = self.group(&selector.name)?;
        let mut picked = group.clone();
        if selector.upstream {
            picked.extend(self.reachable(&group, |m| m.deps.clone()));
        }
        if selector.downstream {
            picked.extend(self.reachable(&group, |m| self.readers_of(&m.name)));
        }
        Ok(picked)
    }

    /// The selector that also builds what `model` reads, for a run of `selector` that lacks
    /// it. The group with a `+` in front has that only for the models of the group itself.
    pub(crate) fn with_inputs_of(&self, model: &str, selector: Option<&Selector>) -> String {
        let of_group = selector.filter(|s| {
            s.name != model && self.group(&s.name).is_ok_and(|group| group.contains(model))
        });
        match of_group {
            Some(s) => format!("+{}{}", s.name, if s.downstream { "+" } else { "" }),
            None => format!("+{model}"),
        }
    }

    /// The models that the name of a selector stands for: at least one.
    fn group(&self, name: &str) -> Result<BTreeSet<String>> {
        if self.get(name).is_some() {
            Ok(BTreeSet::from([name.to_string()]))
        } else if let Some(tag) = name.strip_prefix(TAG) {
            self.with_tag(tag)
        } else if let Some(folder) = name.strip_prefix(PATH) {
            self.in_folder(folder)
        } else {
            bail!("unknown model '{name}'")
        }
    }

    fn with_tag(&self, tag: &str) -> Result<BTreeSet<String>> {
        if tag.is_empty() {
            bail!("'{TAG}' names no tag");
        }
        let found = self.names_where(|m| m.tags.contains(tag));
        if found.is_empty() {
            let tags: BTreeSet<&str> = self
                .models()
                .iter()
                .flat_map(|m| m.tags.iter().map(String::as_str))
                .collect();
            if tags.is_empty() {
                bail!("no model has the tag '{tag}'; no model has any");
            }
            let tags: Vec<&str> = tags.into_iter().collect();
            bail!(
                "no model has the tag '{tag}'; the tags are {}",
                tags.join(", ")
            );
        }
        Ok(found)
    }

    /// The models at any depth in a folder below `models/`. Those given as text are in none.
    fn in_folder(&self, given: &str) -> Result<BTreeSet<String>> {
        let folder = given.trim_end_matches('/');
        if folder.is_empty() {
            bail!("'{PATH}{given}' names no folder");
        }
        let start = format!("{MODELS}/{folder}/");
        let found = self.names_where(|m| m.path.as_ref().is_some_and(|p| p.starts_with(&start)));
        if found.is_empty() {
            let below = folder.strip_prefix(MODELS);
            let hint = match below.map(|rest| (rest, rest.strip_prefix('/'))) {
                Some(("", _)) => "; name a folder below it".to_string(),
                Some((_, Some(rest))) => format!("; leave out '{MODELS}/', as in {PATH}{rest}"),
                _ => String::new(),
            };
            bail!("no model is in {start}{hint}");
        }
        Ok(found)
    }

    fn names_where(&self, wanted: impl Fn(&Model) -> bool) -> BTreeSet<String> {
        let found = self.models().iter().filter(|m| wanted(m));
        found.map(|m| m.name.clone()).collect()
    }

    fn readers_of(&self, name: &str) -> Vec<String> {
        self.models()
            .iter()
            .filter(|m| m.deps.iter().any(|d| d == name))
            .map(|m| m.name.clone())
            .collect()
    }

    /// Every model reachable from `starts` by following `next`.
    fn reachable(
        &self,
        starts: &BTreeSet<String>,
        next: impl Fn(&Model) -> Vec<String>,
    ) -> BTreeSet<String> {
        let mut seen = BTreeSet::new();
        let mut todo: Vec<String> = starts.iter().cloned().collect();
        while let Some(name) = todo.pop() {
            let model = self.get(&name).expect("graph edges name known models");
            for n in next(model) {
                if seen.insert(n.clone()) {
                    todo.push(n);
                }
            }
        }
        seen
    }
}
