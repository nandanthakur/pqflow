//! Which tags of `[columns]` a column of a model has because of what it is made of.
//!
//! A mask ends them: what it makes isn't the tagged value any more. A column whose lineage can't
//! be followed says so, as do those made from it: it may have any tag.

use crate::describe::model_lineage::ModelLineage;
use crate::project::config::{Columns, Config};
use crate::project::dag::Dag;
use crate::project::lineage::{ColumnRef, Lineage};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Default)]
pub(super) struct Inherited {
    pub(super) tags: BTreeSet<String>,
    /// Why there may be more.
    pub(super) unclear: Option<String>,
}

/// Model -> column -> what it inherits. Empty for a project without tags.
pub(super) type Tags = BTreeMap<String, BTreeMap<String, Inherited>>;

pub(super) fn inherited(cfg: &Config, dag: &Dag, lineage: &BTreeMap<String, ModelLineage>) -> Tags {
    let mut all = Tags::new();
    let mut notes = cfg.columns.values().flat_map(BTreeMap::values);
    if notes.all(|notes| notes.tags.is_empty()) {
        return all;
    }
    // In run order, so what a model reads is there.
    for model in dag.models() {
        // What doesn't plan has none, and the catalog says why.
        let columns = lineage[&model.name].iter().flatten();
        let columns = columns.map(|(column, from)| (column.clone(), of(from, &cfg.columns, &all)));
        let columns = columns.collect();
        all.insert(model.name.clone(), columns);
    }
    all
}

fn of(lineage: &Lineage, notes: &Columns, done: &Tags) -> Inherited {
    let from = match lineage {
        Ok(from) => from,
        Err(why) => {
            return Inherited {
                unclear: Some(why.clone()),
                ..Inherited::default()
            }
        }
    };
    let mut found = Inherited::default();
    for ColumnRef { table, column } in from {
        let own = notes.get(table).and_then(|columns| columns.get(column));
        if own.is_some_and(|notes| notes.mask.is_some()) {
            continue;
        }
        found
            .tags
            .extend(own.into_iter().flat_map(|n| n.tags.clone()));
        let Some(before) = done.get(table).and_then(|columns| columns.get(column)) else {
            continue;
        };
        found.tags.extend(before.tags.clone());
        if let (None, Some(_)) = (&found.unclear, &before.unclear) {
            found.unclear = Some(format!("column '{column}' of '{table}' can't be followed"));
        }
    }
    found
}
