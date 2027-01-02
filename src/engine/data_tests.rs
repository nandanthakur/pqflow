//! SQL data tests: each `.sql` file in `data_tests/` holds one SELECT over sources
//! and models that returns the offending rows; it passes when there are none.
//!
//! A file that can't be used is kept with its error and reported as a failed test, so
//! the others still run.

use crate::engine::checks::ensure_readable;
use crate::engine::history;
use crate::engine::query::Reader;
use crate::inputs::work::Work;
use crate::project::config::Severity;
use crate::project::dag::table_refs;
use crate::project::files::DATA_TESTS;
use crate::project::loaded::Loaded;
use crate::project::settings::header_lines;
use crate::project::vars;
use anyhow::{bail, Result};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::BTreeSet;

#[derive(Debug, Clone)]
pub struct SqlTest {
    pub name: String,
    /// The file relative to the project; `None` when the SQL was given as text.
    pub file: Option<String>,
    /// Without calls of the project's functions: their SQL is in it.
    pub sql: String,
    /// As it is in the file.
    pub written: String,
    pub severity: Severity,
    /// The sources and models the SELECT reads: by the names in the SQL when it was only
    /// parsed, as the project writes them after `load`.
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
            file: None,
            sql: sql.to_string(),
            written: sql.to_string(),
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

    /// The file, relative to the project, or what it would be when the SQL was given as text.
    pub fn path(&self) -> String {
        let given = || format!("{DATA_TESTS}/{}.sql", self.name);
        self.file.clone().unwrap_or_else(given)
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
            "quarantine" => bail!(
                "severity \"quarantine\" is only for a check in [tests]: a data test can't say \
                 which row of which model is the bad one"
            ),
            other => bail!("severity must be \"error\" or \"warn\", not '{other}'"),
        });
    }
    Ok(severity.unwrap_or_default())
}

/// Every SQL test of the project, by name.
pub fn load(loaded: &Loaded) -> Result<Vec<SqlTest>> {
    let tests = loaded.files().data_tests()?;
    let parsed = tests.into_iter().map(|(name, file)| {
        let (sql, wrong) = match loaded.config().functions.expanded(&file.sql) {
            Ok(sql) => (sql, None),
            Err(e) => (file.sql.clone(), Some(format!("{e:#}"))),
        };
        let test = SqlTest::parse(&name, &sql);
        let test = SqlTest {
            file: file.path,
            written: file.sql,
            invalid: wrong.or(test.invalid),
            ..test
        };
        match loaded.names_read(&test.reads) {
            Ok(reads) => SqlTest { reads, ..test },
            Err(e) => SqlTest {
                invalid: Some(format!("{e:#}")),
                ..test
            },
        }
    });
    Ok(parsed.collect())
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
pub async fn run(work: &Work<'_>, tests: Vec<SqlTest>) -> Result<Vec<Outcome>> {
    run_with(&mut Reader::new(work), tests).await
}

/// Run every test. One that fails to plan or run doesn't stop the others.
pub async fn run_with(reader: &mut Reader<'_>, tests: Vec<SqlTest>) -> Result<Vec<Outcome>> {
    let work = reader.work;
    if tests.is_empty() {
        return Ok(Vec::new());
    }
    let needed: BTreeSet<String> = tests.iter().flat_map(|t| t.reads.clone()).collect();
    let ctx = reader.context(&needed).await?;
    let mut outcomes = Vec::with_capacity(tests.len());
    for test in tests {
        let result = failing_rows(&ctx, work, &test)
            .await
            .map_err(|e| format!("{e:#}"));
        outcomes.push(Outcome { test, result });
    }
    Ok(outcomes)
}

/// How many rows the test returns; what it reads is registered on `ctx`.
pub(crate) async fn failing_rows(
    ctx: &SessionContext,
    loaded: &Loaded,
    test: &SqlTest,
) -> Result<usize> {
    if let Some(reason) = &test.invalid {
        bail!("{reason}");
    }
    for model in test.reads.iter().filter_map(|t| loaded.dag().get(t)) {
        ensure_readable(ctx, loaded.dag(), model).await?;
    }
    history::register(ctx, loaded, &test.sql).await?;
    let df = vars::plan_query(ctx, &test.sql, loaded.vars()).await?;
    Ok(df.count().await?)
}

/// The text of each test: a line, and the file or the error under a failure.
pub fn lines(outcomes: &[Outcome]) -> Vec<String> {
    let line = |o: &Outcome| {
        let (name, path) = (&o.test.name, o.test.path());
        match &o.result {
            Ok(0) => format!("✓ sql  {name}"),
            Ok(n) => {
                let rows = if *n == 1 { "row" } else { "rows" };
                let (mark, warn) = match o.is_warning() {
                    true => ('⚠', " (warn)"),
                    false => ('✗', ""),
                };
                format!("{mark} sql  {name}  {n} failing {rows}{warn}\n    {path}")
            }
            Err(e) => format!("✗ sql  {name}  could not run\n    {path}: {e}"),
        }
    };
    outcomes.iter().map(line).collect()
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
