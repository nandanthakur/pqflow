//! `pqflow compile`: plan every model in run order without reading built
//! outputs, and describe its reads and optimised plan. With `--substrait` (needs
//! the `substrait` feature) each plan is also written to
//! `<output_dir>/substrait/<model>.substrait`. Writes nothing otherwise.
//!
//! All models share one context: each is planned, described and registered as a view
//! for the ones after it, and one that doesn't plan has its error in its place. A
//! model whose Substrait plan can't be written keeps the file it had.

use crate::engine::query::plan_as_view;
#[cfg(feature = "substrait")]
use crate::engine::query::{ensure_own_name, quote_table};
use crate::inputs::sources::{self, output_context, reads_of};
use crate::inputs::work::Work;
use crate::project::dag::{name_width, reads_line, Model};
use crate::project::output_paths::output_root;
use crate::util::errors::ErrorKind;
#[cfg(feature = "substrait")]
use anyhow::Context;
use anyhow::{anyhow, bail, Result};
use datafusion::prelude::SessionContext;
use std::fmt::Write;
use std::path::Path;

pub struct Report {
    pub text: String,
    pub failed: usize,
    pub total: usize,
}

pub async fn compile(work: &Work<'_>, substrait: bool) -> Result<Report> {
    if substrait && !cfg!(feature = "substrait") {
        let error = anyhow!("Substrait plans need a build with --features substrait");
        return Err(ErrorKind::MissingFeature.error(error));
    }
    let out_dir = if substrait {
        let root = output_root(work)?;
        let Some(local) = root.local_path() else {
            bail!("Substrait output is local only for now; output_dir {root} is not a local path");
        };
        Some(local.join("substrait"))
    } else {
        None
    };
    let ctx = output_context(work, None)?;
    sources::open(&ctx, work, &reads_of(work.dag().models())).await?;
    let width = name_width(work.dag());
    let mut text = String::new();
    let mut failed = 0;
    for model in work.dag().models() {
        text.push_str(&reads_line(model, width));
        let planned = plan_as_view(&ctx, model).await;
        let mut ok = planned.is_ok();
        match planned {
            Ok(plan) => text.push_str(&plan),
            Err(e) => writeln!(text, "error: {e:#}")?,
        }
        if let Some(dir) = &out_dir {
            let status = write_substrait(&ctx, work, model, dir).await;
            ok &= status.is_ok();
            writeln!(text, "{}", substrait_line(model, dir, status))?;
        }
        failed += usize::from(!ok);
        text.push('\n');
    }
    Ok(Report {
        text,
        failed,
        total: work.dag().models().len(),
    })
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
async fn write_substrait(
    ctx: &SessionContext,
    work: &Work<'_>,
    model: &Model,
    dir: &Path,
) -> Result<usize> {
    let name = &model.name;
    ensure_own_name(work, name)?;
    // `plan_as_view` registered the model as a view over its bound plan; `serialize_bytes`
    // takes SQL, so read that view rather than the model's unbound SQL.
    let sql = format!("SELECT * FROM {}", quote_table(name));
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
async fn write_substrait(_: &SessionContext, _: &Work<'_>, _: &Model, _: &Path) -> Result<usize> {
    unreachable!("compile rejects --substrait without the substrait feature")
}
