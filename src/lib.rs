//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.
//!
//! Load a [`Project`] and call a method for each command of the `pqflow` program:
//!
//! ```no_run
//! # async fn example() -> anyhow::Result<()> {
//! let project = pqflow::Project::load("path/to/project")?;
//! let report = project.run(&pqflow::RunOptions::default()).await?;
//! for model in &report.models {
//!     println!("{}: {:?}", model.name, model.status);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The library prints nothing: what `pqflow` prints as it works arrives as
//! [`Event`](event::Event)s at the handler given to [`Loader::on_event`].

// The code is in layers, and each imports only itself and those above it in this list
// (`tests/it/layers.rs` checks it). Code in `src/` names a module by its layer.
#![deny(clippy::print_stdout, clippy::print_stderr)]

mod util;

mod events;

mod storage;

mod database;

mod project;

mod connectors;

mod outputs;

mod engine;

mod describe;

mod interface;

pub use interface::options::{RunOptions, TestOptions, WatchOptions};
pub use interface::project::{Loader, Project};
pub use interface::report::{Failed, RunReport, TestReport};
pub use project::dag::Selector;
pub use storage::lock::LockHeld;

/// The DataFusion that `Project::query` returns a `DataFrame` of.
pub use datafusion;

/// What happens during a command, and the lines `pqflow` prints for it.
pub mod event {
    pub use crate::events::event::Event;
    pub use crate::events::outcomes::{
        Compaction, ModelResult, ModelStats, ModelStatus, TestCounts, TestResult, TestStatus,
    };
    pub use crate::events::report::{Line, Lines};
}

/// What `Project::catalog` returns, and its JSON.
pub mod catalog {
    pub use crate::describe::catalog::{to_json, Catalog};
}

/// What `Project::inspect` returns, and its text and JSON.
pub mod inspect {
    pub use crate::describe::inspect::{
        render, to_json, Column, Overlap, Report, SortEntry, SortLayout, Suggestion, Totals,
    };
}

/// What `Project::compile` returns.
pub mod compile {
    pub use crate::engine::compile::Report;
}

/// The JSON file that `--results` writes.
pub mod results {
    pub use crate::engine::results::{check_path, write, Results};
}

/// The sample inputs that `pqflow gen-data` writes.
pub mod sample {
    pub use crate::engine::gen::{generate, SampleFile};
}

/// The modules, for the tests in `tests/`. Not part of the interface: anything here can
/// change in any version.
#[doc(hidden)]
pub mod internals {
    pub use crate::connectors::built_in::built_in;
    #[cfg(feature = "google-sheets")]
    pub use crate::connectors::google_sheet::api as google_sheets;
    pub use crate::connectors::{google_sheet, sources};
    pub use crate::describe::{catalog, inspect, lineage};
    pub use crate::engine::load::{load_project, Loading};
    pub use crate::engine::{
        as_of, checks, cluster, compile, data_tests, gen, metrics, publish, query, results, runner,
        test_run, test_select, unit_tests, watch,
    };
    pub use crate::events::{event, outcomes, report};
    pub use crate::outputs::{compact, remote_output, snapshot, state};
    pub use crate::project::{config, connector, dag, settings, vars};
    pub use crate::storage::{location, lock, web};
    pub use crate::util::expand;

    pub mod database {
        pub use crate::database::*;
    }
}
