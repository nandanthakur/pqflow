//! The types of source and destination that `built_in` lists, and publishing to a file. Nothing
//! here knows a project: `inputs` opens the sources of one.

pub(crate) mod built_in;
mod column_builder;
mod column_types;
pub(crate) mod databases;
mod encoded_file;
pub(crate) mod file_destination;
pub mod google_sheet;
mod http;
mod http_api;
pub(crate) mod http_destination;
