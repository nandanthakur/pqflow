//! All that is wrong with a project in one error, so that it takes one run to find it and not one
//! for each mistake. The first stays first, and a single one keeps its causes.

use anyhow::{anyhow, Error, Result};
use std::collections::BTreeMap;

/// What is wrong with the models, at most one thing for each.
#[derive(Default)]
pub(crate) struct Mistakes {
    /// By the name of the model.
    models: BTreeMap<String, Error>,
}

impl Mistakes {
    /// What `result` has for the model `name`, unless it is a mistake.
    pub(crate) fn sound<T>(&mut self, name: &str, result: Result<T>) -> Option<T> {
        result
            .map_err(|e| self.models.insert(name.to_string(), e))
            .ok()
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.models.contains_key(name)
    }

    /// An error with these mistakes and then that of `last`, if there are any.
    pub(crate) fn and<T>(self, last: Result<T>) -> Result<T> {
        let mut errors: Vec<Error> = self.models.into_values().collect();
        match last {
            Ok(value) => joined(errors).map_or(Ok(value), Err),
            Err(error) => {
                errors.push(error);
                Err(joined(errors).expect("there is one"))
            }
        }
    }
}

/// Runs `check` for every one of `items`, and fails with what is wrong with any.
pub(crate) fn check_all<T>(
    items: impl IntoIterator<Item = T>,
    check: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    all(items.into_iter().map(check))
}

/// Fails with the errors of all `results`.
pub(crate) fn all(results: impl IntoIterator<Item = Result<()>>) -> Result<()> {
    let errors = results.into_iter().filter_map(Result::err).collect();
    joined(errors).map_or(Ok(()), Err)
}

fn joined(mut errors: Vec<Error>) -> Option<Error> {
    if errors.len() < 2 {
        return errors.pop();
    }
    let lines: Vec<String> = errors.iter().map(|e| format!("{e:#}")).collect();
    Some(anyhow!("{}", lines.join("\n")))
}
