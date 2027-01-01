//! `full_refresh = false`: a model that `--full-refresh` and a new value of a variable leave as it
//! is, because its source may not have the rows any more. Each does an ordinary run instead and
//! says so, as the rest of the project is rebuilt from the same command.

use crate::engine::runner::RunOptions;
use crate::project::dag::{Dag, Model};
use anyhow::{bail, Result};

/// Fail if `--full-refresh` is for models picked by name of which it can rebuild none.
pub(super) fn check(dag: &Dag, options: &RunOptions<'_>) -> Result<()> {
    let selected = dag.models().iter().filter(|m| options.selects(&m.name));
    let selected: Vec<&Model> = selected.collect();
    let none = options.full_refresh && selected.iter().all(|m| !m.full_refresh);
    if options.selected.is_none() || selected.is_empty() || !none {
        return Ok(());
    }
    let names: Vec<&str> = selected.iter().map(|m| m.name.as_str()).collect();
    let (models, set, its) = match names.len() {
        1 => ("model", "which sets", "its source"),
        _ => ("models", "which set", "their sources"),
    };
    bail!(
        "--full-refresh can't rebuild {models} '{}', {set} full_refresh = false; to add the new \
         rows, run without --full-refresh. To rebuild all the same, take the setting out for \
         that run: rows that {its} no longer has are lost",
        names.join("', '")
    )
}

/// The warning that `--full-refresh` doesn't rebuild `model`.
pub(super) fn left_alone(model: &Model) -> String {
    format!(
        "--full-refresh leaves model '{}' as it is, because of full_refresh = false: it gets \
         an ordinary run",
        model.name
    )
}
