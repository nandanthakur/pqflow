//! `[cluster]`: which models run their SELECT on a Ballista cluster, and the
//! tables such a SELECT reads. Workers only compute. pqflow itself sorts,
//! writes and swaps the output (`runner`, `parquet_write`), because workers
//! that write files leave duplicates behind when one of them dies.
//!
//! Everything but the client is compiled without the `cluster` feature, so a project
//! with `[cluster]` still loads. The rules are tested in `tests/it/cluster_rules.rs`,
//! runs on a real cluster in `tests/it/cluster.rs` (`scripts/cluster-test.sh`).

#[cfg(feature = "cluster")]
mod remote;

#[cfg(not(feature = "cluster"))]
use crate::outputs::state::State;
use crate::project::config::{ClusterRule, Config, Source, SourceFormat};
use crate::project::dag::{models_read, reads, Dag, Model};
use crate::project::functions;
use crate::project::loaded::Loaded;
use crate::project::output_paths::model_output;
use crate::storage::location::{Location, Scheme};
use crate::util::errors::causes;
#[cfg(not(feature = "cluster"))]
use crate::util::errors::ErrorKind;
use crate::util::units::human_bytes;
use anyhow::{bail, Context, Result};
#[cfg(not(feature = "cluster"))]
use datafusion::catalog::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::prelude::SessionContext;
#[cfg(not(feature = "cluster"))]
use std::sync::Arc;

#[cfg(feature = "cluster")]
pub(crate) use remote::Job;

/// Without the Cargo feature a run with `[cluster]` stops in `check_supported`.
#[cfg(not(feature = "cluster"))]
#[derive(Clone)]
pub(crate) enum Job {}

#[cfg(not(feature = "cluster"))]
impl Job {
    pub(crate) async fn new(
        _ctx: &SessionContext,
        _loaded: &Loaded,
        _state: &State,
        _model: &Model,
    ) -> Result<Self> {
        bail!(MISSING_FEATURE)
    }

    pub(crate) async fn rows(&self) -> Result<Arc<dyn TableProvider>> {
        match *self {}
    }
}

#[cfg(not(feature = "cluster"))]
const MISSING_FEATURE: &str = "pqflow.toml has [cluster], but this pqflow was built without \
     cluster support; build it with `--features cluster`";

/// Fail before anything is written when the project needs a feature this build lacks.
pub(crate) fn check_supported(cfg: &Config) -> Result<()> {
    #[cfg(not(feature = "cluster"))]
    if cfg.cluster.is_some() {
        return Err(ErrorKind::MissingFeature.error(anyhow::anyhow!(MISSING_FEATURE)));
    }
    let _ = cfg;
    Ok(())
}

/// A model can ask for the cluster only when the project has one.
pub fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    if cfg.cluster.is_some() {
        return Ok(());
    }
    match dag
        .models()
        .iter()
        .find(|m| m.cluster == Some(ClusterRule::Always))
    {
        Some(model) => bail!(
            "model '{}' sets cluster = \"always\", but pqflow.toml has no [cluster]",
            model.name
        ),
        None => Ok(()),
    }
}

/// One table a model reads, as far as the cluster is concerned.
struct Input {
    /// `source 'orders'` or `model 'stg_orders'`.
    label: String,
    /// Its size, or why workers can't read it.
    size: Result<u64, &'static str>,
}

/// Where a model's SELECT runs, and the rule that decided.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Decision {
    pub on_cluster: bool,
    pub why: String,
}

/// Where `model` runs; `None` when the project has no cluster.
pub(crate) async fn place(
    ctx: &SessionContext,
    loaded: &Loaded,
    model: &Model,
) -> Result<Option<Decision>> {
    let Some(cluster) = &loaded.config().cluster else {
        return Ok(None);
    };
    // Nothing to measure for a model that never leaves this machine.
    let inputs = match model.cluster {
        Some(ClusterRule::Never) => Vec::new(),
        _ => inputs(ctx, loaded, model).await?,
    };
    let min = &cluster.min_input;
    decide(model, (min.bytes, &min.text), &inputs).map(Some)
}

fn decide(model: &Model, min_input: (u64, &str), inputs: &[Input]) -> Result<Decision> {
    let decision = |on_cluster, why| Ok(Decision { on_cluster, why });
    if model.cluster == Some(ClusterRule::Never) {
        return decision(false, "cluster = \"never\"".to_string());
    }
    let mut total: u64 = 0;
    for input in inputs {
        match input.size {
            Ok(bytes) => total = total.saturating_add(bytes),
            Err(why) if model.cluster == Some(ClusterRule::Always) => bail!(
                "model '{}' sets cluster = \"always\", but workers cannot read {}: {why}",
                model.name,
                input.label
            ),
            Err(why) => return decision(false, format!("{} {why}", input.label)),
        }
    }
    if model.cluster == Some(ClusterRule::Always) {
        return decision(true, "cluster = \"always\"".to_string());
    }
    let (min, text) = min_input;
    let reads = human_bytes(total);
    match total >= min {
        true => decision(true, format!("reads {reads}, at least min_input {text}")),
        false => decision(false, format!("reads {reads}, less than min_input {text}")),
    }
}

/// What `model` reads, through views.
async fn inputs(ctx: &SessionContext, loaded: &Loaded, model: &Model) -> Result<Vec<Input>> {
    let mut inputs = Vec::new();
    let dag = loaded.dag();
    let views = models_read(dag, &model.deps.iter().cloned().collect());
    let views = views.into_iter().filter(|m| !m.has_output());
    let used = |m: &Model| functions::used(&m.sql).map(|used| format!("{used} in '{}'", m.name));
    if let Some(label) = views.chain([model]).find_map(used) {
        let size = Err("needs a function that only pqflow has");
        inputs.push(Input { label, size });
    }
    let reads = reads(dag, model);
    for name in reads.sources {
        let label = format!("source '{name}'");
        let size = match &loaded.config().sources[name] {
            Source::Connector(_) => Err("is not a file source"),
            Source::File(file) if file.format == SourceFormat::Excel => Err("is an Excel workbook"),
            Source::File(file) if file.format == SourceFormat::Xml => Err("is an XML file"),
            Source::File(file) if file.encoding.is_some() => Err("has an encoding"),
            Source::File(file) if !file.formats.is_empty() => Err("has columns with a format"),
            Source::File(file) if !file.layout.is_plain() => {
                Err("has lines that pqflow reads itself")
            }
            Source::File(file) => {
                size(ctx, &Location::parse(loaded.root(), &file.path)?, &label).await?
            }
        };
        inputs.push(Input { label, size });
    }
    for (name, table) in reads.tables {
        let label = format!("model '{name}'");
        let size = size(ctx, &model_output(loaded, table)?, &label).await?;
        inputs.push(Input { label, size });
    }
    Ok(inputs)
}

/// Ballista's stock workers have an S3 client and no other.
async fn size(
    ctx: &SessionContext,
    location: &Location,
    label: &str,
) -> Result<Result<u64, &'static str>> {
    if location.scheme() != Some(Scheme::S3) {
        return Ok(Err("is not on s3://"));
    }
    let bytes = location.size(ctx).await;
    Ok(Ok(bytes.with_context(|| format!("measuring {label}"))?))
}

/// A query the cluster did not finish.
#[derive(Debug)]
pub(crate) struct QueryFailed(pub String);

impl std::fmt::Display for QueryFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the cluster could not finish the query: {}", self.0)
    }
}

impl std::error::Error for QueryFailed {}

/// The query failure behind `e`: the cluster accepted a query and did not
/// finish it, so running the model again may help. An unreachable scheduler
/// and any local failure are not one.
pub(crate) fn query_failure(e: &anyhow::Error) -> Option<&QueryFailed> {
    causes(e).into_iter().find_map(|cause| {
        let cause = cause.downcast_ref::<DataFusionError>()?;
        match cause.find_root() {
            DataFusionError::External(e) => e.downcast_ref(),
            _ => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    const GB: u64 = 1024 * 1024 * 1024;

    fn model(rule: Option<ClusterRule>) -> Model {
        let sql = BTreeMap::from([("big".to_string(), "SELECT 1 AS n".to_string())]);
        let dag = Dag::from_sql(sql, &BTreeSet::new()).unwrap();
        let mut model = dag.models()[0].clone();
        model.cluster = rule;
        model
    }

    fn input(label: &str, size: Result<u64, &'static str>) -> Input {
        Input {
            label: label.to_string(),
            size,
        }
    }

    fn decided(rule: Option<ClusterRule>, inputs: &[Input]) -> (bool, String) {
        let d = decide(&model(rule), (10 * GB, "10GB"), inputs).unwrap();
        (d.on_cluster, d.why)
    }

    #[test]
    fn the_total_size_decides() {
        let inputs = [
            input("source 'a'", Ok(6 * GB)),
            input("model 'b'", Ok(4 * GB)),
        ];
        let why = "reads 10.0 GB, at least min_input 10GB";
        assert_eq!(decided(None, &inputs), (true, why.to_string()));
        let why = "reads 6.0 GB, less than min_input 10GB";
        assert_eq!(decided(None, &inputs[..1]), (false, why.to_string()));
    }

    #[test]
    fn one_unreadable_input_keeps_a_model_local() {
        let inputs = [
            input("source 'a'", Ok(60 * GB)),
            input("source 'b'", Err("is not on s3://")),
        ];
        let why = "source 'b' is not on s3://";
        assert_eq!(decided(None, &inputs), (false, why.to_string()));
    }

    #[test]
    fn a_models_own_rule_overrides_the_size() {
        use ClusterRule::{Always, Never};
        let small = [input("source 'a'", Ok(1))];
        let big = [input("source 'a'", Ok(60 * GB))];
        assert!(decided(Some(Always), &small).0);
        assert!(!decided(Some(Never), &big).0);
    }

    #[test]
    fn always_names_the_input_workers_cannot_read() {
        let inputs = [input("source 'b'", Err("is not a file source"))];
        let e = decide(&model(Some(ClusterRule::Always)), (GB, "1GB"), &inputs).unwrap_err();
        assert_eq!(
            e.to_string(),
            "model 'big' sets cluster = \"always\", but workers cannot read source 'b': \
             is not a file source"
        );
    }

    #[test]
    fn only_a_failed_query_is_retried() {
        let failed = DataFusionError::External(Box::new(QueryFailed("lost".into())));
        let failed = anyhow::Error::new(failed.context("reading")).context("writing model 'x'");
        assert_eq!(query_failure(&failed).unwrap().0, "lost");
        let local = anyhow::Error::new(DataFusionError::Execution("bad cast".into()));
        assert!(query_failure(&local.context("writing model 'x'")).is_none());
    }
}
