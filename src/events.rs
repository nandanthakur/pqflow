//! What pqflow says while it works, as values that the caller gets: nothing in the library
//! prints. Any layer above `util` may report an event.

pub mod event;
pub mod json;
pub(crate) mod openlineage;
pub mod outcomes;
pub mod report;
