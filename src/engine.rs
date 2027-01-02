//! What the commands do with a project: run its models, test, query, compile and publish them.

pub mod as_of;
pub mod checks;
pub(crate) mod clean;
pub mod cluster;
pub mod compile;
pub mod data_tests;
pub(crate) mod defer;
pub(crate) mod diff;
pub(crate) mod freshness;
pub mod gen;
pub(crate) mod history;
pub(crate) mod load;
pub mod metrics;
pub mod publish;
pub mod query;
pub mod results;
pub mod runner;
pub mod test_run;
pub mod test_select;
pub mod unit_tests;
pub mod watch;
