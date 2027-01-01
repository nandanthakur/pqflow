//! What is different from a model's last build, in words: the reasons that `run --dry-run` and
//! the results of a run give. They only explain: whether a model is up to date is decided by
//! the hash of its definition and by its inputs. An entry from before the parts of a
//! definition were kept has no more to say than that the definition has changed.

use crate::outputs::state::fingerprint::{fingerprint, parts, SQL};
use crate::outputs::state::{Inputs, State};
use crate::project::dag::Model;
use std::collections::{BTreeMap, BTreeSet};

impl State {
    /// Whether a build of `name` that the state can compare with has finished.
    pub(crate) fn has_entry(&self, name: &str) -> bool {
        self.models.contains_key(name)
    }

    /// Whether `name` was ever built, also if its last build failed or it reads what can't be
    /// compared.
    pub(crate) fn was_built(&self, name: &str) -> bool {
        self.has_entry(name) || self.sql.contains_key(name)
    }

    /// How the SQL, the settings and the variables of `model` differ from its last build.
    pub(crate) fn definition_changes(&self, model: &Model) -> Vec<String> {
        let entry = self.models.get(&model.name);
        let changed = entry.filter(|e| e.fingerprint != fingerprint(model));
        let now = parts(model);
        let then = changed.map(|e| &e.parts).filter(|then| !then.is_empty());
        let other = then.map_or_else(BTreeSet::new, |then| different(then, &now));
        let mut why = Vec::new();
        if self.sql_changed(model) {
            why.push("its SQL has changed".to_string());
        }
        let settings = other.iter().filter(|name| **name != SQL);
        why.extend(settings.map(|name| format!("the setting '{name}' has changed")));
        let vars = self.changed_vars(model);
        why.extend(
            vars.iter()
                .map(|v| format!("variable '{v}' has a new value")),
        );
        // One that appends with a new value has nothing to start again for.
        if vars.is_empty() && self.vars_changed(model) && !model.keeps_old_values() {
            why.push("a model it reads was built with new values".to_string());
        }
        if why.is_empty() && changed.is_some() {
            why.push(match other.contains(SQL) {
                true => "only comments or spaces in its SQL have changed".to_string(),
                false => "its definition has changed".to_string(),
            });
        }
        why
    }

    /// How what `model` reads differs from its last build, but for the models `except`.
    pub(crate) fn input_changes(
        &self,
        model: &Model,
        now: &Inputs,
        except: &BTreeSet<&str>,
    ) -> Vec<String> {
        let unmeasured = now.unmeasured.iter();
        let mut why: Vec<String> = unmeasured
            .map(|input| format!("{input} can't be checked for changes"))
            .collect();
        let Some(then) = self.models.get(&model.name).map(|e| &e.inputs) else {
            return why;
        };
        for name in different(&then.sources, &now.sources) {
            let source = format!("source '{name}'");
            if now.unmeasured.contains(&source) {
                continue;
            }
            why.push(match (then.sources.get(name), now.sources.get(name)) {
                (Some(then), Some(now)) if then.files == now.files => {
                    format!("the settings of {source} have changed")
                }
                (Some(_), Some(_)) => format!("{source} has changed"),
                (None, _) => format!("it reads {source} now"),
                (_, None) => format!("it no longer reads {source}"),
            });
        }
        for name in different(&then.models, &now.models) {
            let table = format!("model '{name}'");
            if except.contains(name) || now.unmeasured.contains(&table) {
                continue;
            }
            why.push(match (then.models.get(name), now.models.get(name)) {
                (None, _) => format!("it reads {table} now"),
                (_, None) => format!("it no longer reads {table}"),
                _ => format!("{table} has changed"),
            });
        }
        why
    }

    /// Have the entry of a model that is up to date know the parts of its definition, if an
    /// older pqflow wrote it.
    pub(crate) fn learn_parts(&mut self, model: &Model) {
        if let Some(entry) = self.models.get_mut(&model.name) {
            if entry.fingerprint == fingerprint(model) {
                entry.parts = parts(model);
            }
        }
    }
}

/// The keys whose values aren't the same in both.
fn different<'a, V: PartialEq>(
    then: &'a BTreeMap<String, V>,
    now: &'a BTreeMap<String, V>,
) -> BTreeSet<&'a str> {
    let names = then.keys().chain(now.keys());
    names
        .filter(|name| then.get(*name) != now.get(*name))
        .map(String::as_str)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::fingerprint::tests::model;
    use crate::outputs::state::inputs::tests::{inputs, unmeasured};
    use std::collections::BTreeMap as Map;

    fn built(model: &Model, inputs: Inputs) -> State {
        let mut state = State::default();
        state.record(model, inputs, Map::new());
        state.record_sql(model);
        state.record_vars(model);
        state
    }

    #[test]
    fn a_changed_setting_in_the_header_is_named_alone() {
        let old = model("m", "SELECT id FROM orders");
        let state = built(&old, Inputs::default());
        assert!(state.definition_changes(&old).is_empty());
        let sorted = model("m", "-- pqflow: sort_by=id\nSELECT id FROM orders");
        assert_eq!(
            state.definition_changes(&sorted),
            ["the setting 'sort_by' has changed"]
        );
        let view = model("m", "-- pqflow: materialized=view\nSELECT 1 FROM orders");
        assert_eq!(
            state.definition_changes(&view),
            [
                "its SQL has changed",
                "the setting 'materialized' has changed"
            ]
        );
    }

    #[test]
    fn says_what_is_new_about_a_source() {
        let m = model("m", "SELECT id FROM orders");
        let state = built(&m, inputs("o.parquet", 5));
        let why = |now: &Inputs| state.input_changes(&m, now, &BTreeSet::new());
        assert!(why(&inputs("o.parquet", 5)).is_empty());
        assert_eq!(
            why(&inputs("o.parquet", 6)),
            ["source 'orders' has changed"]
        );
        assert_eq!(
            why(&inputs("other.parquet", 5)),
            ["the settings of source 'orders' have changed"]
        );
        assert_eq!(
            why(&Inputs::default()),
            ["it no longer reads source 'orders'"]
        );
        assert_eq!(
            why(&unmeasured(Inputs::default())),
            ["source 'orders' can't be checked for changes"]
        );
    }

    /// An entry that only has the hash stays up to date, and learns the parts then.
    #[test]
    fn an_older_entry_learns_the_parts() {
        let old = model("m", "SELECT id FROM orders");
        let mut state = built(&old, Inputs::default());
        state.models.get_mut("m").unwrap().parts = Map::new();
        assert!(state.is_up_to_date(&old, &Inputs::default()));
        let sorted = model("m", "-- pqflow: sort_by=id\nSELECT id FROM orders");
        assert_eq!(
            state.definition_changes(&sorted),
            ["its definition has changed"]
        );
        state.learn_parts(&sorted);
        assert!(state.models["m"].parts.is_empty(), "not its definition");
        state.learn_parts(&old);
        assert_eq!(
            state.definition_changes(&sorted),
            ["the setting 'sort_by' has changed"]
        );
    }
}
