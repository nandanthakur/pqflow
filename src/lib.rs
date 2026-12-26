//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.
//!
//! The modules are public for the command line in `main.rs` and for `tests/`.

mod arrow_source;
pub mod as_of;
mod azure_copy;
pub mod catalog;
pub mod checks;
pub mod cluster;
mod column_types;
pub mod compact;
pub mod compile;
pub mod config;
pub mod dag;
pub mod data_tests;
pub mod database;
mod excel;
mod executed_plans;
pub mod expand;
mod files;
pub mod gen;
#[cfg(feature = "google-sheets")]
pub mod google_sheets;
pub mod inspect;
pub mod lineage;
mod load;
mod local_output;
pub mod location;
pub mod lock;
pub mod metrics;
mod object_copy;
mod output_paths;
mod output_types;
mod output_write;
mod outputs;
mod parquet_footer;
mod parquet_write;
mod partition_case;
mod partition_types;
pub mod publish;
pub mod query;
pub mod remote_output;
pub mod report;
pub mod results;
mod row_cache;
pub mod runner;
mod session;
pub mod settings;
pub mod sheet_source;
pub mod snapshot;
mod source_columns;
mod sources;
mod sql;
pub mod state;
pub mod test_select;
pub mod unit_tests;
mod units;
pub mod vars;
pub mod watch;
pub mod web;
mod write_checks;

pub use load::{load_project, load_project_with};
