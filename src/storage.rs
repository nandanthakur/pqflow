//! Paths and what is at them, on a local disk or in remote storage. Nothing here knows what
//! a model is.

pub(crate) mod azure_copy;
pub(crate) mod file_schemas;
pub(crate) mod folder_files;
pub(crate) mod known_columns;
pub mod location;
pub mod lock;
pub(crate) mod object_copy;
pub(crate) mod parquet_footer;
pub(crate) mod remote_lock;
pub(crate) mod table_formats;
pub mod web;
