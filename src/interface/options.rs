//! What a run and a test run are asked to do. Later versions add fields, so start from the
//! default and set what you need.

use crate::project::selector::Selector;

/// The default is what a plain `pqflow run` does: every model that is not up to date.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct RunOptions {
    /// Run only part of the DAG: `"model+".parse()?`. All of it when `None`.
    pub select: Option<Selector>,
    /// Run models that are up to date too, and start the run state over.
    pub full: bool,
    /// Rebuild incremental models from scratch instead of appending.
    pub full_refresh: bool,
    /// Rebuild the frozen partitions of `refresh` models too.
    pub include_frozen: bool,
    /// Run the tests of the selected models and of the sources that they read, and neither
    /// publish nor build on a model that fails one, nor on such a source.
    pub test: bool,
    /// After a failure, still build the models that don't read what failed.
    pub keep_going: bool,
    /// Most models to build at the same time; 0 means one per CPU.
    pub jobs: usize,
    /// Read the models that haven't changed from this other `output_dir`, such as that of
    /// production, instead of building them. Only without `select` are they looked for among all
    /// models; with it, among those that the selected ones read.
    pub defer: Option<String>,
    /// Read only this much of each source, such as `3 days`, counted back from its newest row. Every
    /// selected model is built anew, in an `output_dir` that has nothing but samples, and none is
    /// published. Not with `defer`.
    pub sample: Option<String>,
    /// Publish nothing. What is built waits for a run without this.
    pub no_publish: bool,
    /// How long to wait for another command that writes to the same `output_dir`, such as
    /// `10 minutes`. What is out of date is decided after that. Without it the run fails at once,
    /// with `LockHeld`, as it does when the time is over.
    pub wait: Option<String>,
    /// Send each model's physical plan (`Event::Planned`) before it is built.
    pub explain: bool,
    /// Send each built model's executed plan (`Event::Analyzed`) with its metrics.
    pub analyze: bool,
    /// Tell a data catalogue what each model reads and writes, as OpenLineage events: the path of
    /// a local file, which is replaced, or the `http://` or `https://` address that takes them. An
    /// address that doesn't answer is a warning, not an error. `OPENLINEAGE_NAMESPACE` and
    /// `OPENLINEAGE_API_KEY` in the environment are used if they are set.
    pub openlineage: Option<String>,
}

/// The default runs every test.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct TestOptions {
    /// Run only the tests of part of the DAG and of the sources it reads.
    pub select: Option<Selector>,
    /// Run only the unit tests, which need no data.
    pub unit: bool,
}

/// The default builds one model per CPU and runs no tests.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct WatchOptions {
    /// As in `RunOptions`.
    pub test: bool,
    /// As in `RunOptions`.
    pub jobs: usize,
}
