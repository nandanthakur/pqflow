//! What a model takes from the models it reads: which columns, and what its SQL means with them.
//! It tells that a model stays as it is although another file was written for one it reads.

use crate::outputs::state::inputs::FilesHash;
use crate::outputs::state::{Inputs, State};
use crate::project::dag::Model;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Uses {
    /// A hash of the optimized plan of its SELECT, which names the columns of every `*`. A
    /// column that is new in what it reads changes it, if it means something to the SQL.
    pub plan: String,
    /// The columns of each model that it reads, also those of a filter or a join. None for
    /// `count(*)`.
    pub columns: BTreeMap<String, BTreeSet<String>>,
}

/// A model that was built from an output, and the columns of it that it uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reader {
    pub name: String,
    pub columns: BTreeSet<String>,
}

impl State {
    /// Remember what `name` uses, if it has an entry.
    pub(crate) fn record_uses(&mut self, name: &str, uses: Option<Uses>) {
        if let Some(entry) = self.models.get_mut(name) {
            entry.uses = uses;
        }
    }

    pub(crate) fn uses(&self, name: &str) -> Option<&Uses> {
        self.models.get(name)?.uses.as_ref()
    }

    /// The models that were built from the output `output` of `name`, as `output_id` has it, and
    /// whose columns are known.
    pub(crate) fn readers_of(&self, name: &str, output: &str) -> Vec<Reader> {
        let output = FilesHash::from_id(output);
        let readers = self.models.iter().filter_map(|(reader, entry)| {
            let read = entry.inputs.models.get(name)?;
            let columns = entry.uses.as_ref()?.columns.get(name)?;
            (*read == output).then(|| Reader {
                name: reader.clone(),
                columns: columns.clone(),
            })
        });
        readers.collect()
    }

    /// Whether `model` is built anew only because its SQL or its settings have changed, or
    /// because it reads one of `redefined`, of which that is true. What its sources hold is the
    /// same, so its new output may have the same rows in many columns.
    pub(crate) fn is_redefined(
        &self,
        model: &Model,
        now: &Inputs,
        redefined: &BTreeSet<String>,
    ) -> bool {
        self.models.get(&model.name).is_some_and(|entry| {
            let models = different_models(&entry.inputs, now);
            (!self.is_defined_so(entry, model) || !models.is_empty())
                && now.unmeasured.is_empty()
                && entry.inputs.sources == now.sources
                && !self.vars_changed(model)
                && models.is_subset(&redefined.iter().collect())
        })
    }

    /// Whether nothing is different from the last build of `model` but the files of `same`,
    /// models that it reads.
    pub(crate) fn is_up_to_date_but(
        &self,
        model: &Model,
        now: &Inputs,
        same: &BTreeSet<String>,
    ) -> bool {
        let Some(entry) = self.models.get(&model.name) else {
            return false;
        };
        let then = &entry.inputs;
        let as_before = Inputs {
            models: then.models.clone(),
            ..now.clone()
        };
        then.models.keys().eq(now.models.keys())
            && different_models(then, now).is_subset(&same.iter().collect())
            && self.is_up_to_date(model, &as_before)
    }

    /// Have `name` be built from `inputs`, which give it the same rows.
    pub(crate) fn take_over(&mut self, name: &str, inputs: Inputs) {
        if let Some(entry) = self.models.get_mut(name) {
            entry.inputs = inputs;
        }
    }
}

fn different_models<'a>(then: &'a Inputs, now: &'a Inputs) -> BTreeSet<&'a String> {
    let names = then.models.keys().chain(now.models.keys());
    names
        .filter(|name| then.models.get(*name) != now.models.get(*name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::fingerprint::tests::model;
    use crate::outputs::state::inputs::tests::{inputs, unmeasured};
    use std::collections::BTreeMap as Map;

    fn reading(lines: &str) -> Inputs {
        let models = Map::from([("lines".to_string(), FilesHash::from_id(lines))]);
        Inputs {
            models,
            ..inputs("o.parquet", 5)
        }
    }

    fn built() -> (Model, State) {
        let m = model("m", "SELECT id FROM orders");
        let mut state = State::default();
        state.record(&m, reading("1"), Map::new());
        state.record_sql(&m);
        (m, state)
    }

    #[test]
    fn only_the_files_of_a_model_with_the_same_rows_may_differ() {
        let (m, state) = built();
        let same = BTreeSet::from(["lines".to_string()]);
        assert!(state.is_up_to_date_but(&m, &reading("2"), &same));
        assert!(!state.is_up_to_date_but(&m, &reading("2"), &BTreeSet::new()));
        assert!(!state.is_up_to_date_but(&m, &unmeasured(reading("2")), &same));
        let other_source = Inputs {
            sources: inputs("o.parquet", 6).sources,
            ..reading("2")
        };
        assert!(!state.is_up_to_date_but(&m, &other_source, &same));
        assert!(!state.is_up_to_date_but(&m, &inputs("o.parquet", 5), &same));
        let edited = model("m", "SELECT 1 FROM orders");
        assert!(!state.is_up_to_date_but(&edited, &reading("2"), &same));
    }

    #[test]
    fn readers_are_those_of_that_very_output_with_known_columns() {
        let (_, mut state) = built();
        assert!(state.readers_of("lines", "1").is_empty());
        let columns = BTreeSet::from(["id".to_string()]);
        let uses = Uses {
            plan: "p".to_string(),
            columns: Map::from([("lines".to_string(), columns.clone())]),
        };
        state.record_uses("m", Some(uses));
        let name = "m".to_string();
        assert_eq!(state.readers_of("lines", "1"), [Reader { name, columns }]);
        assert!(state.readers_of("lines", "2").is_empty());
        let saved = State::parse(&toml::to_string(&state).unwrap()).unwrap();
        assert_eq!(saved, state);
    }

    #[test]
    fn a_changed_source_is_no_redefinition() {
        let (_, state) = built();
        let edited = model("m", "SELECT 1 FROM orders");
        let none = BTreeSet::new();
        assert!(state.is_redefined(&edited, &reading("1"), &none));
        assert!(!state.is_redefined(&edited, &reading("2"), &none));
        let lines = BTreeSet::from(["lines".to_string()]);
        assert!(state.is_redefined(&edited, &reading("2"), &lines));
        assert!(!state.is_redefined(&edited, &inputs("o.parquet", 6), &lines));
    }
}
