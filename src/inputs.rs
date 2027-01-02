//! Opening what a project reads: its files, and the sources with a `type`, which it knows only
//! by the traits in `project::connector`.

mod arrow_source;
mod decoded;
mod excel;
pub(crate) mod file_names;
mod json_array;
mod json_source;
mod lines;
mod sampled;
mod source_columns;
pub mod sources;
pub mod work;
mod written;
mod xml;
