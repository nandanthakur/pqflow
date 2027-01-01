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

mod project;

mod inputs;

mod connectors;

mod outputs;

mod engine;

mod describe;

mod interface;

pub use interface::options::{RunOptions, TestOptions, WatchOptions};
pub use interface::project::{Loader, Project};
pub use interface::report::{kind, Failed, Leftovers, RunPlan, RunReport, TestReport};
pub use project::selector::Selector;
pub use storage::lock::LockHeld;
pub use util::errors::ErrorKind;

/// The DataFusion that `Project::query` returns a `DataFrame` of.
pub use datafusion;

/// The traits of a type of source or destination of your own, which `Loader::source_type` and
/// `Loader::destination_type` take. pqflow's own types use the same ones.
///
/// ```no_run
/// use pqflow::connector::{BoxFuture, Opening, Place, Settings, Source, SourceType};
/// use pqflow::datafusion::{catalog::TableProvider, prelude::*};
/// use std::sync::Arc;
///
/// /// `{ type = "numbers", up_to = 10 }`
/// struct Numbers;
///
/// struct UpTo(i64);
///
/// impl SourceType for Numbers {
///     fn name(&self) -> &str {
///         "numbers"
///     }
///
///     fn parse(&self, settings: &Settings) -> anyhow::Result<Arc<dyn Source>> {
///         settings.only(&["up_to"])?;
///         Ok(Arc::new(UpTo(settings.get("up_to")?.unwrap_or(100))))
///     }
/// }
///
/// impl Source for UpTo {
///     fn open<'a>(
///         &'a self,
///         _: Opening<'a>,
///     ) -> BoxFuture<'a, anyhow::Result<Arc<dyn TableProvider>>> {
///         Box::pin(async move {
///             let sql = format!("SELECT value AS n FROM range(1, {})", self.0 + 1);
///             Ok(SessionContext::new().sql(&sql).await?.into_view())
///         })
///     }
///
///     fn place(&self) -> Place {
///         Place::Table("numbers".to_string())
///     }
/// }
///
/// # fn example() -> anyhow::Result<()> {
/// let project = pqflow::Project::loader("path/to/project")
///     .source_type(Numbers)
///     .load()?;
/// # Ok(())
/// # }
/// ```
pub mod connector {
    pub use crate::project::connector::{
        BoxFuture, Destination, DestinationType, Opening, Place, Rows, Settings, Source,
        SourceType, Written,
    };

    /// What a correct source or destination does, as checks to call in a test of yours.
    /// pqflow's own connectors pass them too. A later version may check more.
    ///
    /// ```no_run
    /// # use pqflow::connector::{testing, Destination, Source};
    /// # use std::path::Path;
    /// # async fn example(
    /// #     mine: &dyn Source,
    /// #     to: &dyn Destination,
    /// #     read_back: impl AsyncFn() -> anyhow::Result<Vec<pqflow::datafusion::arrow::array::RecordBatch>>,
    /// # ) -> anyhow::Result<()> {
    /// let rows = testing::source(mine, Path::new(".")).await?;
    /// testing::destination(to, Path::new("."), || read_back()).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub mod testing {
        pub use crate::interface::connector_testing::{destination, source};
    }

    /// For connectors that write SQL, or that send filters to a server: what pqflow's own
    /// databases use for it.
    ///
    /// ```
    /// use pqflow::connector::sql::{quote_ident, quote_literal, without_login};
    ///
    /// let sql = format!("SELECT * FROM {} WHERE city = {}", quote_ident("my orders"), quote_literal("L'Aquila"));
    /// assert_eq!(sql, r#"SELECT * FROM "my orders" WHERE city = 'L''Aquila'"#);
    ///
    /// let error = without_login("no access for 'ann'", "ann", ["s3cret"]);
    /// assert_eq!(error, "no access for (user)");
    /// ```
    pub mod sql {
        pub use crate::util::connection_text::without_login;
        pub use crate::util::filters::Filters;
        pub use crate::util::sql::{is_table_name, quote_ident, quote_literal};
    }
}

/// What happens during a command, and the lines `pqflow` prints for it and writes for
/// `--events`.
pub mod event {
    pub use crate::events::event::Event;
    pub use crate::events::json::{finished, to_json};
    pub use crate::events::outcomes::{
        Action, Compaction, Decision, LeftWhat, Leftover, ModelResult, ModelStats, ModelStatus,
        TestCounts, TestResult, TestStatus, TracedColumn,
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

/// What `Project::diff` returns.
pub mod diff {
    pub use crate::engine::diff::{Diff, Examples};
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
    pub use crate::connectors::google_sheet;
    #[cfg(feature = "google-sheets")]
    pub use crate::connectors::google_sheet::client as google_sheets;
    pub use crate::describe::{catalog, inspect};
    pub use crate::engine::load::{load_project, Loading};
    pub use crate::engine::{
        as_of, checks, cluster, compile, data_tests, gen, metrics, publish, query, results, runner,
        test_run, test_select, unit_tests, watch,
    };
    pub use crate::events::{event, outcomes, report};
    pub use crate::inputs::{sources, work::Work};
    pub use crate::outputs::{compact, remote_output, snapshot, state};
    pub use crate::project::{
        config, dag, files::ProjectFiles, lineage, loaded::Loaded, settings, vars,
    };
    pub use crate::storage::{location, lock, web};
    pub use crate::util::expand;

    pub mod database {
        pub use crate::connectors::databases::*;
    }
}
