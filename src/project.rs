//! What a project says: its config, its models and their settings, where its outputs go and
//! the sessions its limits ask for. Nothing here opens a source or an output.

pub mod config;
pub mod connector;
pub mod dag;
pub mod files;
pub(crate) mod history;
pub mod loaded;
pub(crate) mod output_paths;
pub mod quarantine;
pub(crate) mod selector;
pub(crate) mod session;
pub mod settings;
pub mod vars;
