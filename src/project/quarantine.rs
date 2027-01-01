//! The rows that a model leaves out of its output, by the checks with
//! `severity = "quarantine"`: which checks can have it, and how much may be bad.
//! `Dag::with_quarantine` says which models can have them, and `outputs/quarantine` takes the
//! rows out.
//!
//! A check qualifies when one row alone says whether it is bad.

use crate::project::config::{Check, Config, ModelSettings, RawQuota, Severity};
use anyhow::{anyhow, Result};
use std::collections::BTreeMap;

/// What a model puts into quarantine.
#[derive(Debug, Clone, Default)]
pub struct Quarantine {
    /// Empty for a model that keeps every row.
    pub(crate) rules: Vec<Rule>,
    /// More than this fails the build.
    pub(crate) max: Option<Quota>,
}

impl Quarantine {
    /// Whether no row with a NULL in `column` gets into the output.
    pub(crate) fn has_not_null(&self, column: &str) -> bool {
        let is_it = |rule: &Rule| rule.column == column && matches!(rule.check, Check::NotNull);
        self.rules.iter().any(is_it)
    }
}

/// A check that a row has to pass to get into the output.
#[derive(Debug, Clone)]
pub(crate) struct Rule {
    pub(crate) column: String,
    pub(crate) check: Check,
    /// The SQL condition of a row that fails it.
    pub(crate) bad_row: String,
}

impl Rule {
    /// `amount not_null`.
    pub(crate) fn name(&self) -> String {
        format!("{} {}", self.column, self.check.kind())
    }
}

/// How many rows a run may put into quarantine, or delete with `max_deleted`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Quota {
    Rows(u64),
    /// Of the rows that the run read, or of those that it could delete.
    Percent(f64),
}

impl Quota {
    fn parse(raw: &RawQuota) -> Option<Self> {
        match raw {
            RawQuota::Whole(n) => u64::try_from(*n).ok().map(Self::Rows),
            RawQuota::Text(text) => {
                let percent: f64 = text.strip_suffix('%')?.trim_end().parse().ok()?;
                (0.0..=100.0)
                    .contains(&percent)
                    .then_some(Self::Percent(percent))
            }
            RawQuota::Other(_) => None,
        }
    }

    pub(crate) fn allows(self, rows: u64, of: u64) -> bool {
        match self {
            Self::Rows(most) => rows <= most,
            Self::Percent(percent) => rows as f64 * 100.0 <= percent * of as f64,
        }
    }

    pub(crate) fn text(self) -> String {
        match self {
            Self::Rows(most) => most.to_string(),
            Self::Percent(percent) => format!("{percent}%"),
        }
    }
}

/// The model's `max_quarantined`, if it sets one.
pub(crate) fn max_quarantined(name: &str, settings: &ModelSettings) -> Result<Option<Quota>> {
    quota(name, "max_quarantined", settings.max_quarantined.as_ref())
}

/// The model's `max_deleted`, if it sets one.
pub(crate) fn max_deleted(name: &str, settings: &ModelSettings) -> Result<Option<Quota>> {
    quota(name, "max_deleted", settings.max_deleted.as_ref())
}

fn quota(name: &str, key: &str, raw: Option<&RawQuota>) -> Result<Option<Quota>> {
    let read = |raw| {
        Quota::parse(raw).ok_or_else(|| {
            anyhow!(
                "model '{name}': {key} must be a number of rows or a share such as \"5%\", got {raw}"
            )
        })
    };
    raw.map(read).transpose()
}

/// The checks of each table that put rows into quarantine. Fails for a check that can't, and
/// with what `check_column` says of a table or a column that can't.
pub(crate) fn rules(
    cfg: &Config,
    check_column: impl Fn(&str, &str) -> Result<(), String>,
) -> Result<BTreeMap<String, Vec<Rule>>> {
    let mut rules: BTreeMap<String, Vec<Rule>> = BTreeMap::new();
    for (table, columns) in &cfg.tests {
        for (column, checks) in columns {
            for test in checks {
                if test.severity != Severity::Quarantine {
                    continue;
                }
                let rule = rule(column, &test.check)
                    .and_then(|rule| check_column(table, column).map(|()| rule))
                    .map_err(|why| {
                        anyhow!(
                            "{table}.{column}: {} can't have severity = \"quarantine\": {why}",
                            test.check.kind()
                        )
                    })?;
                rules.entry(table.clone()).or_default().push(rule);
            }
        }
    }
    Ok(rules)
}

fn rule(column: &str, check: &Check) -> Result<Rule, String> {
    let why = match check {
        Check::Unique => {
            "it can't say which of two rows is the bad one; a unique_key keeps the newest of them"
        }
        Check::Relationships { .. } => {
            "it looks at another table; join that table in the model's SQL, and check a column \
             that comes from it with not_null"
        }
        _ => "it isn't about single rows",
    };
    Ok(Rule {
        column: column.to_string(),
        check: check.clone(),
        bad_row: check.bad_row(column).ok_or(why)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(text: &str) -> Option<Quota> {
        Quota::parse(&RawQuota::Text(text.to_string()))
    }

    #[test]
    fn a_quota_is_a_number_of_rows_or_a_share() {
        assert_eq!(Quota::parse(&RawQuota::Whole(0)), Some(Quota::Rows(0)));
        assert_eq!(text("5%"), Some(Quota::Percent(5.0)));
        assert_eq!(text("0.5 %"), Some(Quota::Percent(0.5)));
        assert_eq!(text("0.5%").unwrap().text(), "0.5%");
        assert_eq!(Quota::parse(&RawQuota::Whole(-1)), None);
        for bad in ["5", "%", "-1%", "101%", "NaN%", "five%"] {
            assert_eq!(text(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_share_is_of_the_rows_read() {
        let share = Quota::Percent(5.0);
        assert!(share.allows(5, 100) && !share.allows(6, 100));
        assert!(share.allows(0, 0));
        assert!(Quota::Rows(2).allows(2, 2) && !Quota::Rows(2).allows(3, 1000));
    }
}
