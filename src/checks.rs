//! dbt-style column checks from `[tests.<table>]` in pqflow.toml. Each check
//! compiles to a SQL query that returns the offending rows; it passes when
//! that query returns none.

use crate::config::{Check, Config, Freshness};
use crate::dag::Dag;
use crate::location::Location;
use crate::runner::{base_context, context_with_models, model_output};
use anyhow::{bail, Context, Result};
use std::path::Path;
use std::time::{Duration, SystemTime};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Case {
    pub table: String,
    pub column: String,
    pub check: Check,
}

impl Case {
    pub fn kind(&self) -> &'static str {
        match self.check {
            Check::NotNull => "not_null",
            Check::Unique => "unique",
            Check::AcceptedValues(_) => "accepted_values",
        }
    }

    /// The query that returns this check's failing rows.
    pub fn sql(&self) -> String {
        let t = quote_ident(&self.table);
        let c = quote_ident(&self.column);
        match &self.check {
            Check::NotNull => format!("SELECT * FROM {t} WHERE {c} IS NULL"),
            Check::Unique => format!(
                "SELECT {c}, COUNT(*) AS n FROM {t} WHERE {c} IS NOT NULL \
                 GROUP BY {c} HAVING COUNT(*) > 1"
            ),
            Check::AcceptedValues(values) => {
                let list = values
                    .iter()
                    .map(|v| quote_literal(v))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "SELECT {c}, COUNT(*) AS n FROM {t} WHERE {c} IS NOT NULL \
                     AND CAST({c} AS VARCHAR) NOT IN ({list}) GROUP BY {c}"
                )
            }
        }
    }
}

#[derive(Debug)]
pub struct Outcome {
    pub case: Case,
    pub failing_rows: usize,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.failing_rows == 0
    }
}

/// Every configured check, ordered by table, then column, then as listed.
pub fn cases(cfg: &Config) -> Vec<Case> {
    cfg.tests
        .iter()
        .flat_map(|(table, columns)| {
            columns.iter().flat_map(move |(column, checks)| {
                checks.iter().map(move |check| Case {
                    table: table.clone(),
                    column: column.clone(),
                    check: check.clone(),
                })
            })
        })
        .collect()
}

/// Run every check. Fails early if a table is unknown or a model is unbuilt;
/// failing checks are reported in the outcomes, not as an error.
pub async fn run(project: &Path, cfg: &Config, dag: &Dag) -> Result<Vec<Outcome>> {
    let cases = cases(cfg);
    if cases.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(table) = cfg
        .tests
        .keys()
        .find(|t| dag.get(t).is_none() && !cfg.sources.contains_key(*t))
    {
        bail!("tests name '{table}', which is neither a model nor a source");
    }

    let ctx = context_with_models(project, cfg, dag).await?;
    for model in cfg.tests.keys().filter_map(|t| dag.get(t)) {
        if !model.has_output() {
            let df = ctx
                .sql(&model.sql)
                .await
                .map_err(|e| anyhow::anyhow!("model '{}' does not plan: {e}", model.name))?;
            crate::vars::bind(df, model)
                .map_err(|e| anyhow::anyhow!("model '{}' does not plan: {e:#}", model.name))?;
        } else if !model_output(project, cfg, model)?.exists(&ctx).await? {
            bail!(
                "model '{}' has not been built; run `pqflow run` first",
                model.name
            );
        }
    }
    let mut outcomes = Vec::with_capacity(cases.len());
    for case in cases {
        let label = || format!("{} test on {}.{}", case.kind(), case.table, case.column);
        let failing_rows = ctx
            .sql(&case.sql())
            .await
            .with_context(label)?
            .count()
            .await
            .with_context(label)?;
        outcomes.push(Outcome { case, failing_rows });
    }
    Ok(outcomes)
}

/// One line per check, plus the query under each failure.
pub fn report(outcomes: &[Outcome]) -> String {
    let kind_w = outcomes
        .iter()
        .map(|o| o.case.kind().len())
        .max()
        .unwrap_or(0);
    let target = |o: &Outcome| format!("{}.{}", o.case.table, o.case.column);
    let target_w = outcomes.iter().map(|o| target(o).len()).max().unwrap_or(0);
    let mut out = String::new();
    for o in outcomes {
        let mark = if o.passed() { '✓' } else { '✗' };
        let line = format!(
            "{mark} {:<kind_w$}  {:<target_w$}",
            o.case.kind(),
            target(o)
        );
        if o.passed() {
            out.push_str(line.trim_end());
            out.push('\n');
        } else {
            let rows = if o.failing_rows == 1 { "row" } else { "rows" };
            out.push_str(&format!("{line}  {} failing {rows}\n", o.failing_rows));
            out.push_str(&format!("    {}\n", o.case.sql()));
        }
    }
    out
}

#[derive(Debug, PartialEq, Eq)]
pub enum FreshnessStatus {
    /// Age of the newest file, within the limit.
    Fresh(Duration),
    Stale(Duration),
    Missing(String),
    NoFiles(String),
}

#[derive(Debug)]
pub struct FreshnessOutcome {
    pub source: String,
    pub limit: Freshness,
    pub status: FreshnessStatus,
}

impl FreshnessOutcome {
    pub fn passed(&self) -> bool {
        matches!(self.status, FreshnessStatus::Fresh(_))
    }
}

/// Check every source that sets `freshness`, against one `now`. Needs no
/// models and no tables; a failed read of a source is an error, not a failure.
pub async fn run_freshness(
    project: &Path,
    cfg: &Config,
    now: SystemTime,
) -> Result<Vec<FreshnessOutcome>> {
    let checked: Vec<_> = cfg
        .sources
        .iter()
        .filter_map(|(name, s)| Some((name, s, s.freshness.as_ref()?)))
        .collect();
    if checked.is_empty() {
        return Ok(Vec::new());
    }
    let ctx = base_context(project, cfg)?;
    let mut outcomes = Vec::with_capacity(checked.len());
    for (name, source, freshness) in checked {
        let label = || format!("source '{name}'");
        let loc = Location::parse(project, &source.path).with_context(label)?;
        let status = if !loc.exists(&ctx).await.with_context(label)? {
            FreshnessStatus::Missing(loc.to_string())
        } else {
            match loc.newest_modified(&ctx).await.with_context(label)? {
                None => FreshnessStatus::NoFiles(loc.to_string()),
                Some(newest) => {
                    // A time in the future (clock skew) counts as age zero.
                    let age = now.duration_since(newest).unwrap_or(Duration::ZERO);
                    if age <= freshness.limit {
                        FreshnessStatus::Fresh(age)
                    } else {
                        FreshnessStatus::Stale(age)
                    }
                }
            }
        };
        outcomes.push(FreshnessOutcome {
            source: name.clone(),
            limit: freshness.clone(),
            status,
        });
    }
    Ok(outcomes)
}

/// Freshness lines first, then the column-check report.
pub fn full_report(freshness: &[FreshnessOutcome], outcomes: &[Outcome]) -> String {
    let mut out = String::new();
    for o in freshness {
        let mark = if o.passed() { '✓' } else { '✗' };
        let detail = match &o.status {
            FreshnessStatus::Fresh(age) | FreshnessStatus::Stale(age) => {
                format!("age {}h, limit {}", age.as_secs() / 3600, o.limit.text)
            }
            FreshnessStatus::Missing(loc) => format!("missing at {loc}"),
            FreshnessStatus::NoFiles(loc) => format!("no files at {loc}"),
        };
        out.push_str(&format!("{mark} freshness  {}  {detail}\n", o.source));
    }
    out.push_str(&report(outcomes));
    out
}

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
