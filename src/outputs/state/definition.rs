//! Whether a model is the same as when the run of another `output_dir` built it. That run may read
//! other files, so only the definition counts: the SQL of the model and of the views it reads,
//! its settings and the values of its variables.

use crate::outputs::state::fingerprint::{canonical_vars, parts, sql_hash, SQL};
use crate::outputs::state::State;
use crate::project::dag::{models_read, Dag, Model};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

impl State {
    /// Remember how the output of `model` is built.
    pub(crate) fn record_definition(&mut self, dag: &Dag, model: &Model) {
        self.record_sql(model);
        self.record_vars(model);
        let definition = definition(dag, model);
        self.definitions.insert(model.name.clone(), definition);
    }

    /// Whether `model` was last built as it is defined now. False if that isn't known, as for one
    /// that reads a view and that a pqflow before 0.5 built.
    pub(crate) fn is_built_as(&self, dag: &Dag, model: &Model) -> bool {
        if let Some(then) = self.definitions.get(&model.name) {
            return *then == definition(dag, model);
        }
        self.was_built(&model.name)
            && views_of(dag, model).is_empty()
            && self.definition_changes(model).is_empty()
    }
}

fn views_of<'a>(dag: &'a Dag, model: &Model) -> Vec<&'a Model> {
    let mut read = models_read(dag, &model.deps.iter().cloned().collect());
    read.retain(|m| !m.has_output());
    read
}

/// The variables of a model are also those of the views that it reads.
fn definition(dag: &Dag, model: &Model) -> String {
    let mut settings = parts(model);
    // Without its comments and spaces, which `parts` has.
    settings.remove(SQL);
    let views = views_of(dag, model).into_iter();
    let views: Vec<(&str, String)> = views.map(|v| (v.name.as_str(), sql_hash(v))).collect();
    let mut hasher = DefaultHasher::new();
    (sql_hash(model), settings, canonical_vars(model), views).hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outputs::state::inputs::tests::unmeasured;
    use crate::outputs::state::Inputs;
    use std::collections::{BTreeMap, BTreeSet};

    fn dag(view: &str, model: &str) -> Dag {
        let view = format!("-- pqflow: materialized=view\n{view}");
        let models = [("v", view), ("m", model.to_string())];
        let models = models.map(|(name, sql)| (name.to_string(), sql));
        Dag::from_sql(
            BTreeMap::from(models),
            &BTreeSet::from(["orders".to_string()]),
        )
        .unwrap()
    }

    fn model(dag: &Dag) -> &Model {
        dag.get("m").unwrap()
    }

    /// What is read from a database leaves no entry.
    #[test]
    fn is_known_without_an_entry() {
        let was = dag("SELECT 1 AS n FROM orders", "SELECT n FROM v");
        let mut state = State::default();
        assert!(!state.is_built_as(&was, model(&was)), "never built");
        state.record(model(&was), unmeasured(Inputs::default()), BTreeMap::new());
        state.record_definition(&was, model(&was));
        assert!(state.is_built_as(&was, model(&was)));
        for (view, sql, is_same) in [
            (
                "SELECT 1 AS n  -- one\nFROM orders",
                "SELECT  n FROM v",
                true,
            ),
            ("SELECT 2 AS n FROM orders", "SELECT n FROM v", false),
            ("SELECT 1 AS n FROM orders", "SELECT n + 1 FROM v", false),
            (
                "SELECT 1 AS n FROM orders",
                "-- pqflow: sort_by=n\nSELECT n FROM v",
                false,
            ),
        ] {
            let now = dag(view, sql);
            assert_eq!(
                state.is_built_as(&now, model(&now)),
                is_same,
                "{view}; {sql}"
            );
        }
    }

    #[test]
    fn an_older_state_knows_a_model_without_views() {
        let was = dag("SELECT 1 AS n FROM orders", "SELECT 1 AS n FROM orders");
        let mut state = State::default();
        state.record(model(&was), Inputs::default(), BTreeMap::new());
        state.record_sql(model(&was));
        assert!(state.is_built_as(&was, model(&was)));
        let now = dag("SELECT 1 AS n FROM orders", "SELECT 2 AS n FROM orders");
        assert!(!state.is_built_as(&now, model(&now)));
        let on_view = dag("SELECT 1 AS n FROM orders", "SELECT n FROM v");
        let mut state = State::default();
        state.record(model(&on_view), Inputs::default(), BTreeMap::new());
        state.record_sql(model(&on_view));
        assert!(!state.is_built_as(&on_view, model(&on_view)));
    }
}
