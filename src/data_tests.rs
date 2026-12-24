//! SQL data tests: each `data_tests/<name>.sql` holds one SELECT over sources
//! and models that returns the offending rows; it passes when there are none.
//!
//! A file that can't be used is kept with its error and reported as a failed test, so
//! the others still run.

use crate::checks::ensure_readable;
use crate::config::{Config, Severity};
use crate::dag::{table_refs, Dag};
use crate::query::Reader;
use crate::settings::header_lines;
use crate::vars;
use anyhow::{bail, Context, Result};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::BTreeSet;
use std::path::Path;

/// The folder under the project that holds the tests.
pub const DIR: &str = "data_tests";

#[derive(Debug, Clone)]
pub struct SqlTest {
    pub name: String,
    pub sql: String,
    pub severity: Severity,
    /// The sources and models the SELECT reads.
    pub reads: BTreeSet<String>,
    /// The `$key` variables it uses, sorted.
    pub variables: Vec<String>,
    /// Why the file can't be run, such as a bad header or a syntax error.
    pub invalid: Option<String>,
}

impl SqlTest {
    pub fn parse(name: &str, sql: &str) -> Self {
        let test = SqlTest {
            name: name.to_string(),
            sql: sql.to_string(),
            severity: Severity::Error,
            reads: BTreeSet::new(),
            variables: Vec::new(),
            invalid: None,
        };
        match parts(sql) {
            Ok((severity, reads, variables)) => SqlTest {
                severity,
                reads,
                variables,
                ..test
            },
            Err(e) => SqlTest {
                invalid: Some(format!("{e:#}")),
                ..test
            },
        }
    }

    /// The file, relative to the project.
    pub fn path(&self) -> String {
        format!("{DIR}/{}.sql", self.name)
    }
}

type Parts = (Severity, BTreeSet<String>, Vec<String>);

fn parts(sql: &str) -> Result<Parts> {
    let severity = severity(sql)?;
    // Only a query: any other statement could change data when the test runs.
    let statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    if !matches!(statements.as_slice(), [Statement::Query(_)]) {
        bail!("a data test holds exactly one SELECT");
    }
    Ok((severity, table_refs(sql)?, vars::placeholders(sql)?))
}

fn severity(sql: &str) -> Result<Severity> {
    let mut severity = None;
    for line in header_lines(sql) {
        let (key, value) = line?;
        if key != "severity" {
            bail!("unknown header key '{key}' (a data test takes only severity)");
        }
        if severity.is_some() {
            bail!("severity is set twice in the header");
        }
        severity = Some(match value.trim_matches('"') {
            "error" => Severity::Error,
            "warn" => Severity::Warn,
            other => bail!("severity must be \"error\" or \"warn\", not '{other}'"),
        });
    }
    Ok(severity.unwrap_or_default())
}

/// Every `data_tests/*.sql` under `project`, by name; none without the folder.
pub fn load(project: &Path) -> Result<Vec<SqlTest>> {
    let dir = project.join(DIR);
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let entries = std::fs::read_dir(&dir).with_context(|| format!("reading {}", dir.display()))?;
    let mut tests = Vec::new();
    for entry in entries {
        let path = entry
            .with_context(|| format!("reading {}", dir.display()))?
            .path();
        if path.extension().is_none_or(|e| e != "sql") {
            continue;
        }
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .with_context(|| format!("data test file name {} is not UTF-8", path.display()))?;
        let sql = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        tests.push(SqlTest::parse(name, &sql));
    }
    tests.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(tests)
}

#[derive(Debug)]
pub struct Outcome {
    pub test: SqlTest,
    /// Rows the test returned, or why it could not run.
    pub result: std::result::Result<usize, String>,
}

impl Outcome {
    pub fn passed(&self) -> bool {
        self.result == Ok(0)
    }

    /// Returned rows, but its severity is `warn`. A test that could not run is
    /// always an error.
    pub fn is_warning(&self) -> bool {
        self.result.as_ref().is_ok_and(|rows| *rows > 0) && self.test.severity == Severity::Warn
    }
}

/// `run_with` in a context of its own.
pub async fn run(
    project: &Path,
    cfg: &Config,
    dag: &Dag,
    tests: Vec<SqlTest>,
) -> Result<Vec<Outcome>> {
    run_with(&mut Reader::new(project, cfg, dag), tests).await
}

/// Run every test. One that fails to plan or run doesn't stop the others.
pub async fn run_with(reader: &mut Reader<'_>, tests: Vec<SqlTest>) -> Result<Vec<Outcome>> {
    let (cfg, dag) = (reader.cfg, reader.dag);
    if tests.is_empty() {
        return Ok(Vec::new());
    }
    let needed: BTreeSet<String> = tests.iter().flat_map(|t| t.reads.clone()).collect();
    let ctx = reader.context(&needed).await?;
    let mut outcomes = Vec::with_capacity(tests.len());
    for test in tests {
        let result = failing_rows(&ctx, cfg, dag, &test)
            .await
            .map_err(|e| format!("{e:#}"));
        outcomes.push(Outcome { test, result });
    }
    Ok(outcomes)
}

async fn failing_rows(
    ctx: &SessionContext,
    cfg: &Config,
    dag: &Dag,
    test: &SqlTest,
) -> Result<usize> {
    if let Some(reason) = &test.invalid {
        bail!("{reason}");
    }
    for model in test.reads.iter().filter_map(|t| dag.get(t)) {
        ensure_readable(ctx, dag, model).await?;
    }
    let df = vars::plan_query(ctx, &test.sql, &cfg.resolved_vars).await?;
    Ok(df.count().await?)
}

/// One line per test, plus the file or the error under each failure.
pub fn report(outcomes: &[Outcome]) -> String {
    let mut out = String::new();
    for o in outcomes {
        let name = &o.test.name;
        match &o.result {
            Ok(0) => out.push_str(&format!("✓ sql  {name}\n")),
            Ok(n) => {
                let rows = if *n == 1 { "row" } else { "rows" };
                let (mark, warn) = match o.is_warning() {
                    true => ('⚠', " (warn)"),
                    false => ('✗', ""),
                };
                out.push_str(&format!(
                    "{mark} sql  {name}  {n} failing {rows}{warn}\n    {}\n",
                    o.test.path()
                ));
            }
            Err(e) => out.push_str(&format!(
                "✗ sql  {name}  could not run\n    {}: {e}\n",
                o.test.path()
            )),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_header_and_the_tables() {
        let test = SqlTest::parse(
            "t",
            "-- pqflow: severity=warn\nSELECT * FROM a WHERE x > $n",
        );
        assert_eq!(test.invalid, None);
        assert_eq!(test.severity, Severity::Warn);
        assert_eq!(test.reads, BTreeSet::from(["a".to_string()]));
        assert_eq!(test.variables, ["n"]);
    }

    #[test]
    fn a_file_that_cannot_run_says_why() {
        for (sql, reason) in [
            (
                "-- pqflow: severity=info\nSELECT 1",
                "\"error\" or \"warn\"",
            ),
            ("-- pqflow: sort_by=x\nSELECT 1", "unknown header key"),
            (
                "-- pqflow: severity=warn\n-- pqflow: severity=warn\nSELECT 1",
                "twice",
            ),
            ("SELECT 1; SELECT 2", "exactly one SELECT"),
            ("DROP TABLE a", "exactly one SELECT"),
            ("COPY a TO 'x.parquet'", "exactly one SELECT"),
            ("", "exactly one SELECT"),
            ("SELECT * FROM a WHERE x = $1", "positional"),
        ] {
            let reported = SqlTest::parse("t", sql).invalid.unwrap_or_default();
            assert!(reported.contains(reason), "{sql}: {reported}");
        }
    }
}
