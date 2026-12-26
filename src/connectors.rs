//! The types of source and destination that `built_in` lists, and publishing to a file. Nothing
//! here knows a project: `inputs` opens the sources of one.

pub(crate) mod built_in;
pub(crate) mod database;
pub(crate) mod database_destination;
pub(crate) mod database_source;
mod encoded_file;
pub(crate) mod file_destination;
pub mod google_sheet;
pub(crate) mod http_destination;
