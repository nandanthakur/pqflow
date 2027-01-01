//! Where a model's output and its staging copy are. Paths only; nothing is read.

use crate::project::dag::Model;
use crate::project::loaded::Loaded;
use crate::storage::location::Location;
use anyhow::{Context, Result};

pub(crate) fn output_root(loaded: &Loaded) -> Result<Location> {
    Location::parse(loaded.root(), &loaded.config().output_dir).context("output_dir")
}

/// `<output_dir>/<name>.parquet`, or the `<output_dir>/<name>/` directory
/// for a partitioned or incremental model. One that is `elsewhere` is only read.
pub(crate) fn model_output(loaded: &Loaded, model: &Model) -> Result<Location> {
    match loaded.elsewhere().get(&model.name) {
        Some(elsewhere) => Ok(elsewhere.location.clone()),
        None => Ok(output_in(&output_root(loaded)?, model)),
    }
}

/// `model_output` in the output directory `root`.
pub(crate) fn output_in(root: &Location, model: &Model) -> Location {
    if model.writes_directory() {
        root.join(&model.name)
    } else {
        root.join(&format!("{}.parquet", model.name))
    }
}

/// Where a model is written before it replaces (or is added to) its output:
/// `<output_dir>/.<name>.staging`. The dot keeps it from ever being
/// `<name>.parquet` or `<name>/` of any model, so nothing reads it as an output.
pub(crate) fn staging_output(root: &Location, name: &str) -> Location {
    root.join(&format!(".{name}.staging"))
}

/// The files of an append to a local output that are not all moved in (`local_output`).
pub(crate) fn pending_append(root: &Location, name: &str) -> Location {
    root.join(&format!(".{name}.append"))
}

/// A local output that is being replaced (`local_output`).
pub(crate) fn replaced_output(root: &Location, name: &str) -> Location {
    root.join(&format!(".{name}.old"))
}

/// The rows that models left out of their outputs (`outputs/quarantine`), one file for each. The
/// dot keeps the directory from being any model's output.
pub(crate) fn quarantine_dir(root: &Location) -> Location {
    root.join(".quarantine")
}

pub(crate) fn quarantine_file(root: &Location, name: &str) -> Location {
    quarantine_dir(root).join(&format!("{name}.parquet"))
}

/// The URL DataFusion reads or writes a model's output at. Directory outputs
/// end in `/`: on object stores DataFusion cannot check whether a path is a
/// directory, so without it the path is taken for a single file.
pub(crate) fn output_url(model: &Model, out: &Location) -> String {
    let url = out.url();
    if model.writes_directory() {
        format!("{url}/")
    } else {
        url
    }
}
