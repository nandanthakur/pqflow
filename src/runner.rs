use crate::config::Config;
use crate::dag::Dag;
use anyhow::{bail, Context, Result};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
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

fn model_output(project: &Path, cfg: &Config, name: &str) -> PathBuf {
    project
        .join(&cfg.output_dir)
        .join(format!("{name}.parquet"))
}

pub async fn run(project: &Path, cfg: &Config, dag: &Dag, select: Option<&str>) -> Result<()> {
    let ctx = context(project, cfg).await?;
    std::fs::create_dir_all(project.join(&cfg.output_dir))?;

    for model in dag.models() {
        let name = &model.name;
        let out = model_output(project, cfg, name);
        let skip = select.is_some_and(|s| s != name);

        if !skip {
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
        } else if !skip {
            bail!("model '{name}' produced no output");
        }
    }
    Ok(())
}

pub async fn query(project: &Path, cfg: &Config, dag: &Dag, sql: &str) -> Result<()> {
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
            .await?;
        }
    }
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
