//! `pqflow compile`: plan every model in run order without reading built
//! outputs, and print its reads and optimised plan. With `--substrait` (needs
//! the `substrait` feature) each plan is also written to
//! `<output_dir>/substrait/<model>.substrait`. Writes nothing otherwise.
//!
//! All models share one context: each is planned, printed and registered as a view
//! for the ones after it, and one that doesn't plan prints its error in its place. A
//! model whose Substrait plan can't be written keeps the file it had.

use crate::dag::Model;
use crate::dag::{name_width, reads_line};
use crate::output_paths::output_root;
use crate::sources::context;
use crate::{load_project_with, sheet_source, vars};
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use std::fmt::Write;
use std::path::Path;

pub struct Report {
    pub text: String,
    pub failed: usize,
    pub total: usize,
}

pub async fn compile(project: &Path, substrait: bool) -> Result<Report> {
    compile_with(project, substrait, &[]).await
}

/// `compile` with `--vars key=value` arguments bound in every plan.
pub async fn compile_with(project: &Path, substrait: bool, cli_vars: &[String]) -> Result<Report> {
    if substrait && !cfg!(feature = "substrait") {
        bail!("Substrait plans need a build with --features substrait");
    }
    let (cfg, dag) = load_project_with(project, cli_vars)?;
    let out_dir = if substrait {
        let root = output_root(project, &cfg)?;
        let Some(local) = root.local_path() else {
            bail!("Substrait output is local only for now; output_dir {root} is not a local path");
        };
        Some(local.join("substrait"))
    } else {
        None
    };
    let ctx = context(project, &cfg).await?;
    sheet_source::register_needed(&ctx, &cfg, &dag, &sheet_source::reads_of(dag.models())).await?;
    let width = name_width(&dag);
    let mut text = String::new();
    let mut failed = 0;
    for model in dag.models() {
        text.push_str(&reads_line(model, width));
        let planned = plan(&ctx, model).await;
        let mut ok = planned.is_ok();
        match planned {
            Ok(plan) => text.push_str(&plan),
            Err(e) => writeln!(text, "error: {e:#}")?,
        }
        if let Some(dir) = &out_dir {
            let status = write_substrait(&ctx, model, dir).await;
            ok &= status.is_ok();
            writeln!(text, "{}", substrait_line(model, dir, status))?;
        }
        failed += usize::from(!ok);
        text.push('\n');
    }
    Ok(Report {
        text,
        failed,
        total: dag.models().len(),
    })
}

/// The model's optimised logical plan, indented. The model is registered as a
/// view afterwards so later models read it by name.
pub(crate) async fn plan(ctx: &SessionContext, model: &Model) -> Result<String> {
    let df = vars::bind(
        ctx.sql(&model.sql)
            .await
            .with_context(|| format!("planning model '{}'", model.name))?,
        model,
    )?;
    let plan = df
        .clone()
        .into_optimized_plan()
        .with_context(|| format!("optimising model '{}'", model.name))?;
    ctx.register_table(model.name.as_str(), df.into_view())
        .with_context(|| format!("registering view '{}'", model.name))?;
    Ok(format!("{}\n", plan.display_indent()))
}

fn substrait_line(model: &Model, dir: &Path, status: Result<usize>) -> String {
    let file = dir.join(format!("{}.substrait", model.name));
    match status {
        Ok(bytes) => format!("substrait: wrote {} ({bytes} bytes)", file.display()),
        Err(e) => {
            let previous = if file.exists() {
                "kept previous file"
            } else {
                "no previous file"
            };
            format!("substrait: error: {e:#}; {previous}")
        }
    }
}

#[cfg(feature = "substrait")]
async fn write_substrait(ctx: &SessionContext, model: &Model, dir: &Path) -> Result<usize> {
    let name = &model.name;
    // `plan` registered the model as a view over its bound plan; `serialize_bytes`
    // takes SQL, so read that view rather than the model's unbound SQL.
    let sql = format!("SELECT * FROM {}", crate::sql::quote_ident(name));
    let bytes = datafusion_substrait::serializer::serialize_bytes(&sql, ctx)
        .await
        .with_context(|| format!("converting model '{name}' to Substrait"))?;
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    // Rename over the target so a failed write never truncates the old plan.
    let tmp = dir.join(format!(".{name}.substrait.tmp"));
    std::fs::write(&tmp, &bytes).with_context(|| format!("writing {}", tmp.display()))?;
    let target = dir.join(format!("{name}.substrait"));
    std::fs::rename(&tmp, &target).with_context(|| format!("writing {}", target.display()))?;
    Ok(bytes.len())
}

#[cfg(not(feature = "substrait"))]
async fn write_substrait(_: &SessionContext, _: &Model, _: &Path) -> Result<usize> {
    unreachable!("compile rejects --substrait without the substrait feature")
}
