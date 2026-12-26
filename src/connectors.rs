//! What a project reads from and publishes to: files, and the types of source and destination
//! that `built_in` lists.

pub(crate) mod arrow_source;
pub(crate) mod built_in;
pub(crate) mod database;
pub(crate) mod database_destination;
pub(crate) mod database_source;
mod encoded_file;
pub(crate) mod excel;
pub(crate) mod file_destination;
pub mod google_sheet;
pub(crate) mod http_destination;
pub(crate) mod json_source;
pub(crate) mod source_columns;
pub mod sources;
