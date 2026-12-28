//! dbt-style column checks from `[tests.<table>]` in pqflow.toml. Each check
//! compiles to a SQL query that returns the offending rows; it passes when
//! that query returns none.
//!
//! Source freshness (`run_freshness`) is here too: the age of a source's newest file
//! against its limit.

use crate::engine::query::{quote_table, Reader};
use crate::inputs::sources::base_context;
use crate::inputs::work::Work;
use crate::project::config::{Check, Config, Freshness, Severity};
use crate::project::dag::{Dag, Model};
use crate::project::loaded::Loaded;
use crate::storage::location::Location;
use crate::util::errors::{ErrorKind, ResultExt};
use crate::util::sql::{quote_ident, quote_literal};
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Case {
    pub table: String,
    pub column: String,
    pub check: Check,
    pub severity: Severity,
}

impl Case {
    pub fn kind(&self) -> &'static str {
        match self.check {
            Check::NotNull => "not_null",
            Check::Unique => "unique",
            Check::AcceptedValues(_) => "accepted_values",
            Check::Relationships { .. } => "relationships",
        }
    }

    /// `orders.id unique`, its name in a results file.
    pub fn name(&self) -> String {
        format!("{}.{} {}", self.table, self.column, self.kind())
    }

    /// What an error calls it.
    pub(crate) fn label(&self) -> String {
        format!("{} test on {}.{}", self.kind(), self.table, self.column)
    }

    /// The tables its query reads.
    pub(crate) fn tables(&self) -> BTreeSet<String> {
        let target = match &self.check {
            Check::Relationships { table, .. } => Some(table),
            _ => None,
        };
        target.into_iter().chain([&self.table]).cloned().collect()
    }

    /// The query that returns this check's failing rows.
    pub fn sql(&self) -> String {
        let t = quote_table(&self.table);
        let c = quote_ident(&self.column);
        match &self.check {
            Check::NotNull => format!("SELECT * FROM {t} WHERE {c} IS NULL"),
            Check::Unique => format!(
                "SELECT {c}, COUNT(*) FROM {t} WHERE {c} IS NOT NULL \
                 GROUP BY {c} HAVING COUNT(*) > 1"
            ),
            Check::AcceptedValues(values) => {
                let list = values
                    .iter()
                    .map(|v| quote_literal(v))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "SELECT {c}, COUNT(*) FROM {t} WHERE {c} IS NOT NULL \
                     AND CAST({c} AS VARCHAR) NOT IN ({list}) GROUP BY {c}"
                )
            }
            Check::Relationships { table, column } => {
                let tt = quote_table(table);
                let tc = quote_ident(column);
                format!(
                    "SELECT {c}, COUNT(*) FROM {t} WHERE {c} IS NOT NULL \
                     AND CAST({c} AS VARCHAR) NOT IN \
                     (SELECT CAST({tc} AS VARCHAR) FROM {tt} WHERE {tc} IS NOT NULL) GROUP BY {c}"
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

    /// Failed, but its severity is `warn`.
    pub fn is_warning(&self) -> bool {
        !self.passed() && self.case.severity == Severity::Warn
    }
}

/// Every configured check, ordered by table, then column, then as listed.
pub fn cases(cfg: &Config) -> Vec<Case> {
    cfg.tests
        .iter()
        .flat_map(|(table, columns)| {
            columns.iter().flat_map(move |(column, checks)| {
                checks.iter().map(move |t| Case {
                    table: table.clone(),
                    column: column.clone(),
                    check: t.check.clone(),
                    severity: t.severity,
                })
            })
        })
        .collect()
}

/// Fails when a relationship targets something that is neither a model nor a source.
pub fn validate(cfg: &Config, dag: &Dag) -> Result<()> {
    for case in cases(cfg) {
        if let Check::Relationships { table, .. } = &case.check {
            if dag.get(table).is_none() && !cfg.sources.contains_key(table) {
                bail!(
                    "relationships test on {}.{}: table '{table}' is neither a model nor a source",
                    case.table,
                    case.column
                );
            }
        }
    }
    Ok(())
}

/// `run_with` in a context of its own.
pub async fn run(work: &Work<'_>) -> Result<Vec<Outcome>> {
    run_with(&mut Reader::new(work)).await
}

/// Run every check. Fails early if a table is unknown or a model is unbuilt;
/// failing checks are reported in the outcomes, not as an error.
pub async fn run_with(reader: &mut Reader<'_>) -> Result<Vec<Outcome>> {
    let (cfg, dag) = (reader.work.config(), reader.work.dag());
    let cases = cases(cfg);
    if cases.is_empty() {
        return Ok(Vec::new());
    }
    known_tables(cfg, dag)?;
    let needed: BTreeSet<String> = cases.iter().flat_map(Case::tables).collect();
    let ctx = reader.context(&needed).await?;
    for model in needed.iter().filter_map(|t| dag.get(t)) {
        ensure_readable(&ctx, dag, model).await?;
    }
    let mut outcomes = Vec::with_capacity(cases.len());
    for case in cases {
        let failing_rows = failing_rows(&ctx, reader.work, &case)
            .await
            .with_context(|| case.label())?;
        outcomes.push(Outcome { case, failing_rows });
    }
    Ok(outcomes)
}

/// Fails when `[tests]` names a table that is neither a model nor a source.
pub(crate) fn known_tables(cfg: &Config, dag: &Dag) -> Result<()> {
    let known = |t: &String| dag.get(t).is_some() || cfg.sources.contains_key(t);
    if let Some(table) = cfg.tests.keys().find(|t| !known(t)) {
        bail!("tests name '{table}', which is neither a model nor a source");
    }
    Ok(())
}

/// Fails when a table of `case` has the registered name of another one, as `Top` has that of
/// `top`: the check could read the wrong one and pass. A name that is registered as it is
/// written is left alone.
fn ensure_own_name(loaded: &Loaded, case: &Case) -> Result<()> {
    let models = loaded.dag().models().iter().map(|m| &m.name);
    let names: Vec<&String> = models.chain(loaded.config().sources.keys()).collect();
    for table in case.tables() {
        let registered = quote_table(&table);
        if registered == quote_ident(&table) {
            continue;
        }
        let is_same = |n: &&&String| ***n != table && quote_table(n) == registered;
        if let Some(other) = names.iter().find(is_same) {
            bail!("'{table}' and '{other}' are the same table name in SQL; rename one");
        }
    }
    Ok(())
}

/// How many rows break the check.
pub(crate) async fn failing_rows(
    ctx: &SessionContext,
    loaded: &Loaded,
    case: &Case,
) -> Result<usize> {
    ensure_own_name(loaded, case)?;
    Ok(ctx.sql(&case.sql()).await?.count().await?)
}

/// Fail unless a test can read `model`: a table must be built, so registered on
/// `ctx` (`Reader::context`), and a view must plan.
pub(crate) async fn ensure_readable(ctx: &SessionContext, dag: &Dag, model: &Model) -> Result<()> {
    if !model.has_output() {
        crate::project::vars::check(dag, model)?;
        let df = ctx
            .sql(&model.sql)
            .await
            .map_err(|e| anyhow::anyhow!("model '{}' does not plan: {e}", model.name))
            .of_kind(ErrorKind::Sql)?;
        crate::project::vars::bind(df, model)?;
    } else if !ctx.table_exist(model.name.as_str())? {
        bail!(
            "model '{}' has not been built; run `pqflow run` first",
            model.name
        );
    }
    Ok(())
}

/// The text of each check, aligned with the others: a line, and the query under a failure.
pub fn lines(outcomes: &[Outcome]) -> Vec<String> {
    let kind_w = outcomes
        .iter()
        .map(|o| o.case.kind().len())
        .max()
        .unwrap_or(0);
    let target = |o: &Outcome| format!("{}.{}", o.case.table, o.case.column);
    let target_w = outcomes.iter().map(|o| target(o).len()).max().unwrap_or(0);
    let line = |o: &Outcome| {
        let mark = match (o.passed(), o.is_warning()) {
            (true, _) => '✓',
            (false, true) => '⚠',
            (false, false) => '✗',
        };
        let line = format!(
            "{mark} {:<kind_w$}  {:<target_w$}",
            o.case.kind(),
            target(o)
        );
        if o.passed() {
            return line.trim_end().to_string();
        }
        let rows = if o.failing_rows == 1 { "row" } else { "rows" };
        let warn = if o.is_warning() { " (warn)" } else { "" };
        let (failing, sql) = (o.failing_rows, o.case.sql());
        format!("{line}  {failing} failing {rows}{warn}\n    {sql}")
    };
    outcomes.iter().map(line).collect()
}

#[derive(Debug, PartialEq, Eq)]
pub enum FreshnessStatus {
    /// Age of the newest file, within the limit.
    Fresh(Duration),
    Stale(Duration),
    Missing(String),
    NoFiles(String),
    /// A web source whose response has no `Last-Modified`.
    NoDate(String),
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

    /// What the report prints after the source name.
    pub fn detail(&self) -> String {
        match &self.status {
            FreshnessStatus::Fresh(age) | FreshnessStatus::Stale(age) => {
                format!("age {}h, limit {}", age.as_secs() / 3600, self.limit.text)
            }
            FreshnessStatus::Missing(loc) => format!("missing at {loc}"),
            FreshnessStatus::NoFiles(loc) => format!("no files at {loc}"),
            FreshnessStatus::NoDate(loc) => format!("server gave no date at {loc}"),
        }
    }
}

/// Check every source that sets `freshness`, against one `now`. Needs no
/// models and no tables; a failed read of a source is an error, not a failure.
pub async fn run_freshness(loaded: &Loaded, now: SystemTime) -> Result<Vec<FreshnessOutcome>> {
    let checked: Vec<_> = loaded
        .config()
        .sources
        .files()
        .filter_map(|(name, f)| Some((name, f, f.freshness.as_ref()?)))
        .collect();
    if checked.is_empty() {
        return Ok(Vec::new());
    }
    let ctx = base_context(loaded)?;
    let mut outcomes = Vec::with_capacity(checked.len());
    for (name, file, freshness) in checked {
        let label = || format!("source '{name}'");
        let loc = Location::parse(loaded.root(), &file.path).with_context(label)?;
        let status = if !loc.exists(&ctx).await.with_context(label)? {
            FreshnessStatus::Missing(loc.to_string())
        } else {
            match loc.newest_modified(&ctx).await.with_context(label)? {
                None if loc.is_web() => FreshnessStatus::NoDate(loc.to_string()),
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

/// The line of each freshness check.
pub fn freshness_lines(outcomes: &[FreshnessOutcome]) -> Vec<String> {
    let line = |o: &FreshnessOutcome| {
        let mark = if o.passed() { '✓' } else { '✗' };
        format!("{mark} freshness  {}  {}", o.source, o.detail())
    };
    outcomes.iter().map(line).collect()
}
