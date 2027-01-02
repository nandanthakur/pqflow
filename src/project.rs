//! What a project says: its config, its models and their settings, where its outputs go and
//! the sessions its limits ask for. Nothing here opens a source or an output.

mod accents;
pub(crate) mod column_notes;
pub mod config;
pub mod connector;
pub mod dag;
pub(crate) mod exact_decimals;
pub(crate) mod far_times;
pub mod files;
pub(crate) mod functions;
pub(crate) mod history;
mod json_text;
pub(crate) mod kept_values;
mod keyed_hash;
pub mod lineage;
pub mod loaded;
pub(crate) mod output_paths;
pub(crate) mod pivot;
pub mod quarantine;
mod run_order;
pub(crate) mod selector;
pub(crate) mod session;
pub mod settings;
mod similar_text;
pub mod vars;
