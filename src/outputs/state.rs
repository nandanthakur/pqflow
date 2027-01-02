//! What `pqflow run` remembers between runs, so it can skip a model whose
//! definition and inputs have not changed:
//!
//! - `fingerprint`: the definition, as a hash;
//! - `inputs`: what the model read, measured once in a run;
//! - `changes`: what is different from the last build, in words;
//! - `definition`: the definition, to compare it with that of another project's run;
//! - `uses`: which columns of other models it took;
//! - `lost`: outputs without a model, and renames;
//! - `file`: loading and saving all of it.

mod changes;
mod definition;
mod file;
mod fingerprint;
mod inputs;
mod lost;
mod uses;

use crate::project::dag::Model;
use crate::project::vars::key_of_entry;
use file::VERSION;
pub use file::{read_saved, StateFile, STATE_FILE};
use fingerprint::{canonical_vars, fingerprint, parts, sql_hash, SQL};
pub(crate) use inputs::{is_never_measured, output_id};
pub use inputs::{Inputs, Measured};
pub(crate) use lost::Likeness;
use lost::{Orphan, Renaming};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
pub(crate) use uses::{Reader, Uses};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    fingerprint: String,
    /// A hash of each part of the definition, to say which one has changed. Empty in an
    /// entry of version 0.4 until the model is skipped or built again.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    parts: BTreeMap<String, String>,
    inputs: Inputs,
    /// What it takes from the models it reads. `None` if it reads none, or that isn't known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    uses: Option<Uses>,
    /// A `refresh` model's partitions: date text -> unix seconds of the last
    /// refresh. Empty for every other model.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    refreshed: BTreeMap<String, i64>,
    /// The day it was built on, in UTC, for a model that is another one on the next.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    day: Option<String>,
    /// Where version 0.2 had what `State::vars` has now.
    #[serde(default, skip_serializing)]
    vars: BTreeMap<String, String>,
}

/// One successful publish: which output went to which table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Published {
    /// For whoever reads the file; `target` also covers the server.
    pub table: String,
    pub target: String,
    /// `output_id` of the output that was published.
    pub output: String,
    /// A hash of the table and its server alone, which finds the table once the model is gone.
    /// `None` in a state from before pqflow kept it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<String>,
    /// The model that the table is marked for, if it had another name then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

impl Published {
    fn is_same_table(&self, other: &Self) -> bool {
        self.table == other.table && self.target == other.target
    }

    /// As `is_same_table`, whatever the key is.
    fn is_same_place(&self, other: &Self) -> bool {
        let same_place = self.place.is_some() && self.place == other.place;
        same_place || self.is_same_table(other)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    version: i64,
    #[serde(default)]
    models: BTreeMap<String, Entry>,
    /// The objects of each directory output in remote storage, as sorted
    /// paths relative to the output. Apart from `models` because a list says
    /// what the output is, not whether it is up to date: `forget`, `--full`
    /// and removing the model from the project all keep it. An output with no
    /// list here is read by prefix.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    outputs: BTreeMap<String, Vec<String>>,
    /// Each model's last successful publish. Apart from `models` because it
    /// says what a database holds: rebuilding a model does not change that.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    published: BTreeMap<String, Published>,
    /// The others of a model with several destinations. Apart from `published`, which older
    /// versions read.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    also_published: BTreeMap<String, Vec<Published>>,
    /// Where models that are still there were published before, and aren't any more.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    no_longer_published: BTreeMap<String, Vec<Published>>,
    /// A hash of the SQL each model was last built with. Apart from `models`
    /// because it says what wrote an output's rows: an incremental model keeps
    /// them through `forget`, `--full` and a source that can't be measured.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    sql: BTreeMap<String, String>,
    /// The variable values each model was last built with, as `type=text`, for those that
    /// use any. Apart from `models` for the same reason as `sql`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    vars: BTreeMap<String, BTreeMap<String, String>>,
    /// A hash of all that decided how each model was last built but the data
    /// (`definition`). Apart from `models` for the same reason as `sql`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    definitions: BTreeMap<String, String>,
    /// The outputs are made from this much of the data (`run --sample`), such as `3 days`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sample: Option<String>,
    /// The models that have gone from the project since they were built.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    orphans: BTreeMap<String, Orphan>,
    /// Set from the first to the last step of a rename.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    renaming: Option<Renaming>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            version: VERSION,
            models: BTreeMap::new(),
            outputs: BTreeMap::new(),
            published: BTreeMap::new(),
            also_published: BTreeMap::new(),
            no_longer_published: BTreeMap::new(),
            sql: BTreeMap::new(),
            vars: BTreeMap::new(),
            definitions: BTreeMap::new(),
            sample: None,
            orphans: BTreeMap::new(),
            renaming: None,
        }
    }
}

impl State {
    /// True if `model` was built from its current definition and `inputs`. A
    /// `refresh` model never is: its partitions come due as time passes.
    pub fn is_up_to_date(&self, model: &Model, inputs: &Inputs) -> bool {
        model.refresh.is_none()
            && inputs.unmeasured.is_empty()
            && self
                .models
                .get(&model.name)
                .is_some_and(|e| self.is_defined_so(e, model) && e.inputs == *inputs)
    }

    /// True if `model` has an entry built from its current definition, so its
    /// output is known to match it (inputs are not compared).
    pub fn built_as_defined(&self, model: &Model) -> bool {
        self.models
            .get(&model.name)
            .is_some_and(|e| self.is_defined_so(e, model))
    }

    /// Whether the build of `entry` had the definition that `model` has now. Comments and
    /// spaces are in the fingerprint, as it was so first, but they make no other model.
    fn is_defined_so(&self, entry: &Entry, model: &Model) -> bool {
        if entry.fingerprint == fingerprint(model) {
            return true;
        }
        let settings = |parts: &BTreeMap<String, String>| {
            let mut settings = parts.clone();
            settings.remove(SQL);
            settings
        };
        // An older entry doesn't say what has changed.
        !entry.parts.is_empty()
            && settings(&entry.parts) == settings(&parts(model))
            && self.sql.get(&model.name) == Some(&sql_hash(model))
            && self.vars.get(&model.name).cloned().unwrap_or_default() == canonical_vars(model)
    }

    /// True if `model` was built with other variable values than it has now.
    /// A model that wasn't built, or was built without variables, is not changed.
    pub fn vars_changed(&self, model: &Model) -> bool {
        self.vars
            .get(&model.name)
            .is_some_and(|vars| *vars != canonical_vars(model))
    }

    /// The variables that make `vars_changed` true. Empty when only a model it reads has new
    /// values.
    pub(crate) fn changed_vars(&self, model: &Model) -> Vec<String> {
        let now = canonical_vars(model);
        let Some(then) = self.vars.get(&model.name) else {
            return Vec::new();
        };
        let names: BTreeSet<&String> = now.keys().chain(then.keys()).collect();
        let changed = names.into_iter().filter(|name| !name.is_empty());
        changed
            .filter(|name| now.get(*name) != then.get(*name))
            .cloned()
            .collect()
    }

    /// The key that `model` was built with too, when it had another value.
    pub(crate) fn changed_key(&self, model: &Model) -> Option<String> {
        let then = self.vars.get(&model.name)?;
        let now = canonical_vars(model).into_iter();
        let mut changed = now.filter(|(name, mark)| then.get(name).is_some_and(|t| t != mark));
        changed.find_map(|(name, _)| key_of_entry(&name).map(str::to_string))
    }

    /// Remember that the output of `model` is built with the values it has now.
    pub(crate) fn record_vars(&mut self, model: &Model) {
        match canonical_vars(model) {
            vars if vars.is_empty() => self.vars.remove(&model.name),
            vars => self.vars.insert(model.name.clone(), vars),
        };
    }

    /// This state with the variable values of its entries, as version 0.2 wrote them, in
    /// `vars`.
    fn with_vars_of_entries(mut self) -> Self {
        for (name, entry) in &mut self.models {
            let vars = std::mem::take(&mut entry.vars);
            if !vars.is_empty() {
                self.vars.entry(name.clone()).or_insert(vars);
            }
        }
        self
    }

    /// Make `vars_changed` true for `name` until it is built again: a model it reads
    /// was built with new values, and the run may end before this one is.
    pub(crate) fn mark_vars_changed(&mut self, name: &str) {
        if self.models.contains_key(name) || self.sql.contains_key(name) {
            // No variable has an empty name, so this equals no set of values.
            let vars = self.vars.entry(name.to_string()).or_default();
            vars.insert(String::new(), String::new());
        }
    }

    /// When each partition of `model` was last refreshed. Empty when the
    /// model has no entry or was changed since, so every partition is due.
    pub fn refreshed(&self, model: &Model) -> BTreeMap<String, i64> {
        self.models
            .get(&model.name)
            .filter(|e| self.is_defined_so(e, model))
            .map(|e| e.refreshed.clone())
            .unwrap_or_default()
    }

    /// Remember that `model` was just built from `inputs`, with its
    /// partitions' refresh times.
    pub fn record(&mut self, model: &Model, inputs: Inputs, refreshed: BTreeMap<String, i64>) {
        if !inputs.unmeasured.is_empty() {
            self.models.remove(&model.name);
            return;
        }
        let entry = Entry {
            fingerprint: fingerprint(model),
            parts: parts(model),
            inputs,
            uses: None,
            refreshed,
            day: None,
            vars: BTreeMap::new(),
        };
        self.models.insert(model.name.clone(), entry);
    }

    /// Remember the day that `model` was built on, if it has an entry.
    pub(crate) fn record_day(&mut self, name: &str, day: String) {
        if let Some(entry) = self.models.get_mut(name) {
            entry.day = Some(day);
        }
    }

    pub(crate) fn built_on(&self, name: &str) -> Option<&str> {
        self.models.get(name)?.day.as_deref()
    }

    /// Forget a model, so it is rebuilt next time.
    pub fn forget(&mut self, name: &str) {
        self.models.remove(name);
    }

    /// True if `model` was last built with other SQL than it has now, comments
    /// and spacing aside. One built before the SQL was kept is not changed.
    pub(crate) fn sql_changed(&self, model: &Model) -> bool {
        self.sql
            .get(&model.name)
            .is_some_and(|hash| *hash != sql_hash(model))
    }

    /// Remember that the output of `model` is built with its SQL.
    pub(crate) fn record_sql(&mut self, model: &Model) {
        self.sql.insert(model.name.clone(), sql_hash(model));
    }

    /// True if `now` is what the last successful publish of `name` wrote.
    pub(crate) fn is_published(&self, name: &str, now: &Published) -> bool {
        self.published_to(name)
            .any(|was| was.is_same_table(now) && was.output == now.output)
    }

    /// The last publish of `name` to each of its destinations.
    fn published_to(&self, name: &str) -> impl Iterator<Item = &Published> {
        let others = self.also_published.get(name).into_iter().flatten();
        self.published.get(name).into_iter().chain(others)
    }

    fn set_published(&mut self, name: &str, list: Vec<Published>) {
        let mut list = list.into_iter();
        self.published.remove(name);
        self.also_published.remove(name);
        self.published
            .extend(list.next().map(|first| (name.to_string(), first)));
        let others: Vec<Published> = list.collect();
        if !others.is_empty() {
            self.also_published.insert(name.to_string(), others);
        }
    }

    pub(crate) fn record_published(&mut self, name: &str, published: Published) {
        let owner = self.owner(name, &published);
        let published = Published { owner, ..published };
        let mut list: Vec<Published> = self.published_to(name).cloned().collect();
        match list.iter_mut().find(|was| was.is_same_place(&published)) {
            Some(was) => *was = published,
            None => list.push(published),
        }
        self.set_published(name, list);
    }

    /// The model that the table of `now` is marked for, if `name` had another name then.
    pub(crate) fn owner(&self, name: &str, now: &Published) -> Option<String> {
        let before = self.no_longer_published.get(name).into_iter().flatten();
        let mut known = self.published_to(name).chain(before);
        known.find(|was| was.is_same_table(now))?.owner.clone()
    }

    /// The recorded objects of `name`'s directory output, if it has a list.
    pub fn output_list(&self, name: &str) -> Option<&[String]> {
        self.outputs.get(name).map(Vec::as_slice)
    }

    pub(crate) fn set_output_list(&mut self, name: &str, list: Vec<String>) {
        self.outputs.insert(name.to_string(), list);
    }

    /// This state without its entries, so every model is built, but with what
    /// says how the outputs are now.
    fn without_entries(self) -> Self {
        Self {
            models: BTreeMap::new(),
            ..self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::fingerprint::tests::model;
    use crate::outputs::state::inputs::tests::{inputs, unmeasured};
    use std::collections::BTreeMap as Map;

    /// A database source has no state entry, and a build that starts or fails forgets it.
    #[test]
    fn the_sql_is_kept_when_the_entry_is_not() {
        let mut state = State::default();
        let old = model("m", "SELECT 1 FROM orders");
        let new = model("m", "SELECT 2 FROM orders");
        assert!(!state.sql_changed(&old), "never built");
        state.record(&old, unmeasured(Inputs::default()), Map::new());
        state.record_sql(&old);
        state.forget("m");
        assert!(state.models.is_empty());
        assert!(state.sql_changed(&new));
        assert!(!state.sql_changed(&old));
    }

    #[test]
    fn the_variable_values_are_kept_when_the_entry_is_not() {
        let with = |country: &str| {
            let vars = toml::from_str(&format!("country = \"{country}\"")).unwrap();
            let mut model = model("m", "SELECT * FROM orders WHERE country = $country");
            model.needed_vars = crate::project::vars::from_config(&vars).unwrap();
            model
        };
        let mut state = State::default();
        assert!(!state.vars_changed(&with("DE")), "never built");
        // What reads a database gets no entry.
        state.record(&with("DE"), unmeasured(Inputs::default()), Map::new());
        state.record_vars(&with("DE"));
        state.forget("m");
        assert!(state.models.is_empty());
        assert!(state.vars_changed(&with("SE")));
        assert!(!state.vars_changed(&with("DE")));
        state.record_vars(&model("m", "SELECT * FROM orders"));
        assert!(state.vars.is_empty());
    }

    #[test]
    fn the_variable_values_of_an_older_state_are_read() {
        let text = "version = 1\n[models.m]\nfingerprint = \"x\"\n[models.m.inputs]\n\
                    [models.m.vars]\ncountry = \"text=DE\"\n";
        let state = State::parse(text).unwrap();
        assert!(state.vars_changed(&model("m", "SELECT 1")));
        let saved = State::parse(&toml::to_string(&state).unwrap()).unwrap();
        assert_eq!(saved, state);
        assert!(!state.vars.is_empty());
    }

    #[test]
    fn matches_only_the_recorded_definition_and_inputs() {
        let m = model("a", "SELECT * FROM orders");
        let mut state = State::default();
        assert!(!state.is_up_to_date(&m, &inputs("o.parquet", 5)));
        state.record(&m, inputs("o.parquet", 5), Map::new());
        assert!(state.is_up_to_date(&m, &inputs("o.parquet", 5)));
        assert!(!state.is_up_to_date(&m, &inputs("o.parquet", 6)));
        assert!(!state.is_up_to_date(&m, &inputs("other.parquet", 5)));
        let edited = model("a", "SELECT id FROM orders");
        assert!(!state.is_up_to_date(&edited, &inputs("o.parquet", 5)));
    }

    #[test]
    fn a_model_with_a_remote_input_is_never_up_to_date() {
        let m = model("a", "SELECT * FROM orders");
        let remote = unmeasured(inputs("s3://bucket/orders.parquet", 5));
        let mut state = State::default();
        state.record(&m, remote.clone(), Map::new());
        assert!(state.models.is_empty());
        // Even an entry that matches (from an older state file) is not trusted.
        state.models.insert(
            "a".into(),
            Entry {
                fingerprint: fingerprint(&m),
                parts: Map::new(),
                inputs: remote.clone(),
                uses: None,
                refreshed: Map::new(),
                day: None,
                vars: Map::new(),
            },
        );
        assert!(!state.is_up_to_date(&m, &remote));
    }

    const REFRESH: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
        -- pqflow: partition_by=day\n-- pqflow: refresh=[{ within = \"3 days\", every = \"run\" }]\n";

    #[test]
    fn a_refresh_model_is_never_up_to_date() {
        let m = model("a", &format!("{REFRESH}SELECT * FROM orders"));
        let mut state = State::default();
        state.record(&m, inputs("o.parquet", 5), Map::new());
        assert!(!state.is_up_to_date(&m, &inputs("o.parquet", 5)));
    }

    #[test]
    fn refresh_times_belong_to_the_current_definition() {
        let m = model("a", &format!("{REFRESH}SELECT * FROM orders"));
        let times = Map::from([("2026-01-31".to_string(), 100)]);
        let mut state = State::default();
        assert!(state.refreshed(&m).is_empty());
        state.record(&m, inputs("o.parquet", 5), times.clone());
        assert_eq!(state.refreshed(&m), times);
        let edited = model("a", &format!("{REFRESH}SELECT id FROM orders"));
        assert!(state.refreshed(&edited).is_empty());
    }
}
