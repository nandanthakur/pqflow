//! The checks of a table as the catalog lists them.

use crate::engine::checks::cases;
use crate::project::config::{Bound, Check, Config, Severity};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize)]
pub(super) struct TestEntry {
    /// `None` for a check of the table.
    column: Option<String>,
    checks: Vec<CheckEntry>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CheckEntry {
    NotNull {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
    },
    Unique {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
    },
    AcceptedValues {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        values: Vec<String>,
    },
    Relationships {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        table: String,
        column: String,
    },
    Range {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<Bound>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<Bound>,
    },
    Pattern {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        pattern: String,
    },
    NewestRows {
        #[serde(skip_serializing_if = "Option::is_none")]
        severity: Option<&'static str>,
        at_least: Bound,
    },
    Columns {
        types: BTreeMap<String, String>,
    },
}

/// The checks that `[tests]` has of `table`.
pub(super) fn tests_for(cfg: &Config, table: &str) -> Vec<TestEntry> {
    let mut entries: Vec<TestEntry> = Vec::new();
    for case in cases(cfg).into_iter().filter(|c| c.table == table) {
        let severity = match case.severity {
            Severity::Error => None,
            Severity::Warn => Some("warn"),
            Severity::Quarantine => Some("quarantine"),
        };
        let column = (!matches!(case.check, Check::Columns(_))).then_some(case.column);
        let check = match case.check {
            Check::NotNull => CheckEntry::NotNull { severity },
            Check::Unique => CheckEntry::Unique { severity },
            Check::AcceptedValues(values) => CheckEntry::AcceptedValues { severity, values },
            Check::Relationships { table, column } => CheckEntry::Relationships {
                severity,
                table,
                column,
            },
            Check::Range { min, max } => CheckEntry::Range { severity, min, max },
            Check::Pattern(pattern) => CheckEntry::Pattern { severity, pattern },
            Check::NewestRows { at_least } => CheckEntry::NewestRows { severity, at_least },
            Check::Columns(types) => CheckEntry::Columns { types },
        };
        match entries.last_mut().filter(|e| e.column == column) {
            Some(entry) => entry.checks.push(check),
            None => entries.push(TestEntry {
                column,
                checks: vec![check],
            }),
        }
    }
    entries
}
