//! The order that models run in: each after those that it reads.
//!
//! Tests: `tests/it/dag.rs`.

use anyhow::{bail, Result};
use std::collections::{BTreeMap, BTreeSet};

/// Name -> the models that it reads, for those that aren't in the order yet.
type Pending<'a> = BTreeMap<&'a str, &'a [String]>;

/// The names of `pending` in order. Kahn's algorithm; ties break alphabetically so the order is
/// stable.
pub(super) fn run_order(mut pending: Pending<'_>) -> Result<Vec<String>> {
    let mut done: BTreeSet<&str> = BTreeSet::new();
    let mut order = Vec::with_capacity(pending.len());
    while let Some(next) = pending
        .iter()
        .find(|(_, deps)| deps.iter().all(|dep| done.contains(dep.as_str())))
        .map(|(name, _)| *name)
    {
        pending.remove(next);
        done.insert(next);
        order.push(next.to_string());
    }
    if !pending.is_empty() {
        bail!("cycle detected: {}", find_cycle(&pending).join(" -> "));
    }
    Ok(order)
}

/// Every model left after the sort reads at least one other leftover model,
/// so following those edges must revisit a model.
fn find_cycle<'a>(pending: &Pending<'a>) -> Vec<&'a str> {
    let mut path = Vec::new();
    let mut current = *pending.keys().next().expect("non-empty");
    loop {
        if let Some(start) = path.iter().position(|name| *name == current) {
            let mut cycle = path.split_off(start);
            cycle.push(current);
            return cycle;
        }
        path.push(current);
        let mut deps = pending[current].iter().map(String::as_str);
        let next = deps.find(|dep| pending.contains_key(dep));
        current = next.expect("leftover model reads a leftover model");
    }
}
