//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.
//!
//! The code is in layers, and each imports only itself and those above it in this list
//! (`tests/it/layers.rs` checks it). Code in `src/` names a module by its layer; the names
//! below are for the command line in `main.rs` and for `tests/`.

mod util;

mod events;

mod storage;

pub mod database;

mod project;

mod connectors;

mod outputs;

mod engine;

mod describe;

#[cfg(feature = "google-sheets")]
pub use connectors::google_sheets;
pub use connectors::sheet_source;
pub use describe::{catalog, inspect, lineage};
pub use engine::load::{load_project, load_project_with};
pub use engine::{
    as_of, checks, cluster, compile, data_tests, gen, metrics, publish, query, results, runner,
    test_run, test_select, unit_tests, watch,
};
pub use events::{event, outcomes, report};
pub use outputs::{compact, remote_output, snapshot, state};
pub use project::{config, dag, settings, vars};
pub use storage::{location, lock, web};
pub use util::expand;
