use crate::config::Config;
use crate::dag::Dag;
use anyhow::{bail, Context, Result};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Build a SessionContext with all sources registered.
async fn context(project: &Path, cfg: &Config) -> Result<SessionContext> {
    let ctx = SessionContext::new();
    for (name, rel) in &cfg.sources {
        let path = project.join(rel);
        if !path.exists() {
            bail!(
                "source '{name}' not found at {} (try `pqflow gen-data` first)",
                path.display()
            );
        }
        ctx.register_parquet(
            name.as_str(),
            path.to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await
        .with_context(|| format!("registering source '{name}'"))?;
    }
    Ok(ctx)
}

pub(crate) fn model_output(project: &Path, cfg: &Config, name: &str) -> PathBuf {
    project
        .join(&cfg.output_dir)
        .join(format!("{name}.parquet"))
}

/// Run the models in `selected` (all of them when `None`) in DAG order.
/// Unselected models are not rebuilt, but their existing outputs are
/// registered so selected models can read them.
pub async fn run(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    selected: Option<&BTreeSet<String>>,
) -> Result<()> {
    let is_selected = |name: &str| selected.is_none_or(|s| s.contains(name));
    check_upstream_built(project, cfg, dag, &is_selected)?;

    let ctx = context(project, cfg).await?;
    std::fs::create_dir_all(project.join(&cfg.output_dir))?;

    for model in dag.models() {
        let name = &model.name;
        let out = model_output(project, cfg, name);
        let selected = is_selected(name);

        if selected {
            let t = Instant::now();
            let df = ctx
                .sql(&model.sql)
                .await
                .with_context(|| format!("planning model '{name}'"))?;
            df.write_parquet(
                out.to_str().unwrap(),
                DataFrameWriteOptions::new().with_single_file_output(true),
                None,
            )
            .await
            .with_context(|| format!("writing model '{name}'"))?;
            println!("✓ {name:<24} -> {}  ({:.2?})", out.display(), t.elapsed());
        }

        // Make this model's output queryable by downstream models.
        if out.exists() {
            ctx.register_parquet(
                name.as_str(),
                out.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await?;
        } else if selected {
            bail!("model '{name}' produced no output");
        }
    }
    Ok(())
}

/// Fail before running anything if a selected model reads a model that will
/// not run and has no output yet.
fn check_upstream_built(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    is_selected: &impl Fn(&str) -> bool,
) -> Result<()> {
    for model in dag.models().iter().filter(|m| is_selected(&m.name)) {
        for dep in &model.deps {
            if !is_selected(dep) && !model_output(project, cfg, dep).exists() {
                bail!(
                    "model '{}' reads '{dep}', which is not selected and has not been built; \
                     try --select +{}",
                    model.name,
                    model.name
                );
            }
        }
    }
    Ok(())
}

/// A context with every source and every model output built so far.
pub(crate) async fn context_with_models(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
) -> Result<SessionContext> {
    let ctx = context(project, cfg).await?;
    for model in dag.models() {
        let name = &model.name;
        let out = model_output(project, cfg, name);
        if out.exists() {
            ctx.register_parquet(
                name.as_str(),
                out.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await
            .with_context(|| format!("registering model '{name}'"))?;
        }
    }
    Ok(ctx)
}

pub async fn query(project: &Path, cfg: &Config, dag: &Dag, sql: &str) -> Result<()> {
    let ctx = context_with_models(project, cfg, dag).await?;
    ctx.sql(sql).await?.show().await?;
    Ok(())
}

/// One line per model in run order: `name  <- dep, dep (source)`.
pub fn render_dag(dag: &Dag) -> String {
    let width = dag.models().iter().map(|m| m.name.len()).max().unwrap_or(0);
    dag.models()
        .iter()
        .map(|m| {
            let inputs: Vec<String> = m
                .sources
                .iter()
                .map(|s| format!("{s} (source)"))
                .chain(m.deps.iter().cloned())
                .collect();
            let inputs = if inputs.is_empty() {
                "(nothing)".to_string()
            } else {
                inputs.join(", ")
            };
            format!("{:<width$}  <- {inputs}\n", m.name)
        })
        .collect()
}
