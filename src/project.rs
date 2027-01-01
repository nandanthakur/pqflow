//! What a project says: its config, its models and their settings, where its outputs go and
//! the sessions its limits ask for. Nothing here opens a source or an output.

pub mod config;
pub mod connector;
pub mod dag;
pub(crate) mod exact_decimals;
pub(crate) mod far_times;
pub mod files;
pub(crate) mod history;
pub(crate) mod json_text;
pub(crate) mod kept_values;
pub mod lineage;
pub mod loaded;
pub(crate) mod output_paths;
pub mod quarantine;
pub(crate) mod selector;
pub(crate) mod session;
pub mod settings;
pub mod vars;
