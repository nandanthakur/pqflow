//! Outputs whose model isn't in the project any more, and giving one to another model. A model
//! that gets another name is a new one to a run, so without this its old rows would be left
//! behind without a word (`outputs/rename`).

use crate::outputs::state::fingerprint::sql_hash;
use crate::outputs::state::{Entry, Published, State};
use crate::project::dag::{Dag, Model};
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// What the state knew of a model when it went away.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Orphan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entry: Option<Entry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vars: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    published: Option<Published>,
    /// All the others that it was ever published to. Older versions read `published`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    also_published: Vec<Published>,
}

impl Orphan {
    fn of_published(published: Vec<Published>) -> Self {
        let mut published = published.into_iter();
        Self {
            sql: None,
            entry: None,
            vars: None,
            published: published.next(),
            also_published: published.collect(),
        }
    }

    fn all_published(&self) -> Vec<Published> {
        let all = self.published.iter().chain(&self.also_published);
        all.cloned().collect()
    }
}

/// A rename that has begun. Files are still to be moved as long as the state has it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Renaming {
    from: String,
    to: String,
}

/// Why an output without a model may be the earlier one of another model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Likeness {
    SameSql,
    HasHistory,
    /// The state is from before it had the settings of a model, or a `--full` has emptied it.
    Unknown,
}

impl State {
    /// Keep the entries of the models in `dag`, and what is known of the others as orphans.
    pub fn retain_models(&mut self, dag: &Dag) {
        self.orphans.retain(|name, _| dag.get(name).is_none());
        let names = self.models.keys().chain(self.sql.keys());
        let gone = names.filter(|name| dag.get(name).is_none());
        let gone: BTreeSet<String> = gone.cloned().collect();
        for name in gone {
            let orphan = self.take(&name);
            self.orphans.insert(name, orphan);
        }
        self.vars.retain(|name, _| dag.get(name).is_some());
    }

    /// Put apart where each model was published that isn't one of its places any more. `places`
    /// has the table and the `Published::place` of those.
    pub(crate) fn retain_places(&mut self, name: &str, places: &[(&str, String)]) {
        let is_current = |was: &Published| match &was.place {
            Some(place) => places.iter().any(|(_, now)| now == place),
            None => places.iter().any(|(table, _)| *table == was.table),
        };
        let known = self.published_to(name).cloned();
        let (current, gone): (Vec<_>, Vec<_>) = known.partition(is_current);
        if !gone.is_empty() {
            self.set_published(name, current);
            let before = self.no_longer_published.entry(name.to_string());
            let before = before.or_default();
            before.retain(|was| !gone.iter().any(|gone| gone.is_same_place(was)));
            before.extend(gone);
        }
    }

    /// Everything about `name` but the list of its objects.
    fn take(&mut self, name: &str) -> Orphan {
        self.definitions.remove(name);
        let mut published: Vec<Published> = self.published_to(name).cloned().collect();
        published.extend(self.no_longer_published.remove(name).unwrap_or_default());
        self.set_published(name, Vec::new());
        Orphan {
            sql: self.sql.remove(name),
            entry: self.models.remove(name),
            vars: self.vars.remove(name),
            ..Orphan::of_published(published)
        }
    }

    /// The orphans that may be what `model` was called before: those with its SQL, or else those
    /// that kept a history, or else those that may have. Whether their outputs are still there isn't known here.
    pub(crate) fn earlier_names(&self, model: &Model) -> Vec<(String, Likeness)> {
        let sql = sql_hash(model);
        let like = |orphan: &Orphan| {
            let entry = orphan.entry.as_ref();
            if orphan.sql.as_ref() == Some(&sql) {
                return Some(Likeness::SameSql);
            }
            match entry.map(|entry| &entry.parts) {
                Some(parts) if parts.contains_key("keep_history") => Some(Likeness::HasHistory),
                Some(parts) if !parts.is_empty() => None,
                _ => Some(Likeness::Unknown),
            }
        };
        let found = self.orphans.iter();
        let found = found.filter_map(|(name, orphan)| Some((name.clone(), like(orphan)?)));
        let found: Vec<_> = found.collect();
        let best = found.iter().map(|(_, likeness)| *likeness).min();
        let is_best = |(_, likeness): &(String, Likeness)| Some(*likeness) == best;
        found.into_iter().filter(is_best).collect()
    }

    /// Whether the rename of `from` to `to` has begun. Fails if it is another one.
    pub(crate) fn has_begun_rename(&self, from: &str, to: &str) -> Result<bool> {
        match &self.renaming {
            Some(renaming) if renaming.from == from && renaming.to == to => Ok(true),
            _ => self.check_no_rename().map(|()| false),
        }
    }

    /// Fail if a rename was killed: both names may have a part of the rows.
    pub(crate) fn check_no_rename(&self) -> Result<()> {
        let Some(Renaming { from, to }) = &self.renaming else {
            return Ok(());
        };
        bail!(
            "the rename of '{from}' to '{to}' was not finished; finish it with \
             `pqflow rename {from} {to}`"
        )
    }

    pub(crate) fn begin_rename(&mut self, from: &str, to: &str) {
        let (from, to) = (from.to_string(), to.to_string());
        self.renaming = Some(Renaming { from, to });
    }

    /// Have what is known of `from` be about `to`.
    pub(crate) fn finish_rename(&mut self, from: &str, to: &str) {
        let taken = self.take(from);
        let orphan = self.orphans.remove(from);
        let orphan = orphan.unwrap_or(taken);
        let published = orphan.all_published();
        let Orphan {
            sql, entry, vars, ..
        } = orphan;
        self.forget_output(to);
        let to = || to.to_string();
        self.sql.extend(sql.map(|sql| (to(), sql)));
        self.models.extend(entry.map(|entry| (to(), entry)));
        self.vars.extend(vars.map(|vars| (to(), vars)));
        // Its table has the mark of the first name for good.
        let published = published.into_iter().map(|p| Published {
            owner: p.owner.or_else(|| Some(from.to_string())),
            ..p
        });
        self.set_published(&to(), published.collect());
        let list = self.outputs.remove(from);
        self.outputs.extend(list.map(|list| (to(), list)));
        self.renaming = None;
    }

    /// The models that are gone, and where each was published.
    pub(crate) fn orphans(&self) -> Vec<(String, Vec<Published>)> {
        let orphans = self.orphans.iter();
        orphans
            .map(|(name, orphan)| (name.clone(), orphan.all_published()))
            .collect()
    }

    /// The models that are still there, and where each was published before.
    pub(crate) fn no_longer_published(&self) -> Vec<(String, Vec<Published>)> {
        let left = self.no_longer_published.iter();
        left.map(|(name, list)| (name.clone(), list.clone()))
            .collect()
    }

    /// Forget the files of the orphan `name`, but not its table.
    pub(crate) fn forget_files(&mut self, name: &str) {
        self.outputs.remove(name);
        let orphan = self.orphans.remove(name);
        let published = orphan.map(|o| o.all_published()).unwrap_or_default();
        self.keep_orphan_tables(name, published);
    }

    fn keep_orphan_tables(&mut self, name: &str, published: Vec<Published>) {
        if !published.is_empty() {
            let orphan = Orphan::of_published(published);
            self.orphans.insert(name.to_string(), orphan);
        }
    }

    /// Forget the table `gone`: of the orphan `name`, whose files are forgotten, or of a model that
    /// isn't published there any more.
    pub(crate) fn forget_table(&mut self, name: &str, gone: &Published) {
        if let Some(orphan) = self.orphans.remove(name) {
            let mut left = orphan.all_published();
            left.retain(|table| table != gone);
            self.keep_orphan_tables(name, left);
        }
        if let Some(mut left) = self.no_longer_published.remove(name) {
            left.retain(|table| table != gone);
            if !left.is_empty() {
                self.no_longer_published.insert(name.to_string(), left);
            }
        }
    }

    /// A state from before `place` was kept learns it from `now` when the model is skipped.
    pub(crate) fn learn_place(&mut self, name: &str, now: &Published) {
        let others = self.also_published.get_mut(name).into_iter().flatten();
        let all = self.published.get_mut(name).into_iter().chain(others);
        for was in all.filter(|was| was.is_same_table(now)) {
            was.place.clone_from(&now.place);
        }
    }

    /// Forget all about the output of `name`, which is going to be deleted.
    pub(crate) fn forget_output(&mut self, name: &str) {
        self.take(name);
        self.outputs.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::fingerprint::tests::model;
    use crate::outputs::state::Inputs;

    const HISTORY: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                           -- pqflow: unique_key=id\n-- pqflow: keep_history=true\n";

    fn state(models: &[Model]) -> State {
        let mut state = State::default();
        for model in models {
            state.record(model, Inputs::default(), BTreeMap::new());
            state.record_sql(model);
        }
        state.set_output_list("old", vec!["a.parquet".to_string()]);
        let dag = Dag::from_sql(BTreeMap::new(), &BTreeSet::new()).unwrap();
        state.retain_models(&dag);
        State::parse(&toml::to_string(&state).unwrap()).unwrap()
    }

    #[test]
    fn the_same_sql_comes_before_a_history() {
        let old = model("old", &format!("{HISTORY}SELECT id, ts FROM orders"));
        let other = model("other", &format!("{HISTORY}SELECT ts, id FROM orders"));
        let table = model("plain", "SELECT 1 FROM orders");
        let state = state(&[old, other, table]);
        let name = |sql: &str| state.earlier_names(&model("new", &format!("{HISTORY}{sql}")));
        assert_eq!(
            name("SELECT id, ts FROM orders"),
            [("old".to_string(), Likeness::SameSql)]
        );
        assert_eq!(
            name("SELECT * FROM orders"),
            ["old", "other"].map(|name| (name.to_string(), Likeness::HasHistory))
        );
    }

    #[test]
    fn a_renamed_model_is_up_to_date() {
        let mut state = state(&[model("old", "SELECT 1 FROM orders")]);
        let new = model("new", "SELECT 1 FROM orders");
        assert!(!state.has_begun_rename("old", "new").unwrap());
        state.begin_rename("old", "new");
        assert!(state.has_begun_rename("old", "new").unwrap());
        assert!(state.has_begun_rename("old", "other").is_err());
        state.finish_rename("old", "new");
        assert!(state.check_no_rename().is_ok() && state.orphans.is_empty());
        assert!(state.is_up_to_date(&new, &Inputs::default()));
        assert_eq!(state.output_list("new").unwrap(), ["a.parquet"]);
        assert!(state.output_list("old").is_none());
    }
}
