//! Opening the sources of a project as tables. The database types are in `database`, below
//! `project`, because the config is checked against their list.

pub(crate) mod arrow_source;
pub(crate) mod excel;
#[cfg(feature = "google-sheets")]
pub mod google_sheets;
pub mod sheet_source;
pub(crate) mod source_columns;
pub(crate) mod sources;
