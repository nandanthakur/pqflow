//! What a project reads from and publishes to: files, and the types of source and destination
//! that `built_in` lists. The database types are in `database`.

pub(crate) mod arrow_source;
pub(crate) mod built_in;
pub(crate) mod database_source;
pub(crate) mod excel;
pub mod google_sheet;
pub(crate) mod postgres_destination;
pub(crate) mod source_columns;
pub mod sources;
