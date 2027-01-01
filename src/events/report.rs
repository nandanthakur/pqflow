//! The text of events: `Lines` turns each into what `pqflow` prints for it. It prints
//! nothing itself.

use crate::events::event::Event;
pub use crate::events::outcomes::ModelStats;
use crate::events::outcomes::{Compaction, TestCounts};
pub use crate::util::files::disk_size;
pub use crate::util::units::{duration, human_bytes, thousands};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn counted(count: usize, what: &str) -> String {
    let end = if count == 1 { "" } else { "s" };
    format!("{} {what}{end}", thousands(count as u64))
}

impl ModelStats {
    /// `✓ name   97,994 rows   1.9 MB   133ms  -> path`, or `✓ name   view   133ms`
    /// for a view.
    pub fn line(&self, name_width: usize) -> String {
        if self.view {
            return format!(
                "✓ {:<name_width$}  {:>20}  {:>9}  {:>7}",
                self.name,
                "view",
                "",
                duration(self.elapsed)
            )
            .trim_end()
            .to_string();
        }
        let rows = match (self.partitions, self.refresh, self.total_rows) {
            (Some((rewrote, total)), _, _) => format!("rewrote {rewrote} of {total} partitions"),
            (None, Some((checked, rewrote)), _) => format!(
                "checked {checked}, rewrote {rewrote}, {} unchanged",
                checked - rewrote
            ),
            (None, None, Some(total)) => format!(
                "+{} of {} rows",
                thousands(self.rows_written),
                thousands(total)
            ),
            (None, None, None) => format!("{} rows", thousands(self.rows_written)),
        };
        format!(
            "✓ {:<name_width$}  {rows:>20}  {:>9}  {:>7}  -> {}{}",
            self.name,
            human_bytes(self.bytes),
            duration(self.elapsed),
            self.location,
            if self.cluster { "  (cluster)" } else { "" }
        )
    }
}

impl TestCounts {
    /// `tests: 4 passed, 1 warning`, for the end of a run.
    fn of_run(&self) -> String {
        if self.ran() + self.not_run == 0 {
            return "no tests selected".to_string();
        }
        let warnings = if self.warned == 1 {
            "warning"
        } else {
            "warnings"
        };
        let mut line = format!("tests: {} passed", self.passed);
        for (n, what) in [
            (self.warned, warnings),
            (self.failed, "failed"),
            (self.not_run, "not run"),
        ] {
            if n > 0 {
                line.push_str(&format!(", {n} {what}"));
            }
        }
        line
    }

    /// `, 2 warnings`, or nothing.
    pub(crate) fn warnings(&self) -> String {
        match self.warned {
            0 => String::new(),
            1 => ", 1 warning".to_string(),
            w => format!(", {w} warnings"),
        }
    }
}

/// What `pqflow` prints for an event, without the newline at its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Line {
    Out(String),
    Err(String),
}

/// Turns the events of a command into the lines `pqflow` prints. It remembers how long the
/// names of a run's models are, to align them.
#[derive(Debug, Default)]
pub struct Lines {
    name_width: AtomicUsize,
}

impl Lines {
    /// `None` for an event the command line says nothing about.
    pub fn line(&self, event: &Event) -> Option<Line> {
        let width = self.name_width.load(Ordering::Relaxed);
        let text = match event {
            Event::Warning(text) => return Some(Line::Err(format!("warning: {text}"))),
            Event::Waiting(text) => return Some(Line::Err(text.clone())),
            Event::Retrying { why, .. } => {
                return Some(Line::Err(format!("{why}; trying once more")))
            }
            Event::RunFailed { error } => return Some(Line::Err(format!("error: {error}"))),
            Event::RunStarted { run_id, models } => {
                let longest = models.iter().map(String::len).max().unwrap_or(0);
                self.name_width.store(longest, Ordering::Relaxed);
                format!("run id: {run_id}")
            }
            Event::Sampled {
                source,
                column: Some(column),
                after: Some(after),
                ..
            } => format!("sampling {source}: {column} > {after}"),
            Event::Sampled { source, why, .. } => {
                let why = why.as_deref().unwrap_or("it has no time to go by");
                format!("reading all of {source}: {why}")
            }
            Event::Deferred { models, from } => {
                let count = counted(models.len(), "model");
                format!("reading {count} from {from}: {}", models.join(", "))
            }
            Event::Planned { model, plan } => format!("── plan: {model} ──\n{plan}"),
            Event::Placed {
                model,
                on_cluster,
                why,
            } => {
                let side = match on_cluster {
                    true => "on the cluster",
                    false => "here",
                };
                format!("{model} runs {side}: {why}")
            }
            // `run --dry-run` prints them as a whole.
            Event::Decided(_) => return None,
            // `Built` and the command's error say it.
            Event::Traced { .. } | Event::Building { .. } | Event::ModelFailed { .. } => {
                return None
            }
            Event::UpToDate { model } => skipped_line(model, width),
            Event::NotBuilt { model, why } => format!("- {model:<width$}  not built: {why}"),
            Event::Built(stats) => stats.line(width),
            Event::Quarantined { rows: 0, .. } => return None,
            // The warning has the number.
            Event::LeftOut { .. } => return None,
            Event::Quarantined {
                model,
                rows,
                checks,
            } => {
                let what = if *rows == 1 { "row" } else { "rows" };
                format!(
                    "⚠ {model:<width$}  {} {what} in quarantine: {}",
                    thousands(*rows),
                    failed_checks(checks)
                )
            }
            Event::Analyzed { model, label, plan } => {
                format!("── analyze: {model} · {label} ──\n{plan}")
            }
            Event::SnapshotKept { model, path } => format!("snapshot {model} -> {path}"),
            Event::Erased {
                model,
                keys,
                snapshots,
            } => {
                let keys = keys.map_or("keys".to_string(), |keys| counted(keys, "key"));
                let snapshots = counted(*snapshots, "snapshot");
                format!("⌫ {model}  erased {keys}, deleted {snapshots} with them")
            }
            Event::Published {
                model,
                table,
                rows,
                replaced,
                elapsed,
            } => {
                let rows = thousands(*rows);
                let what = match replaced {
                    true => format!("published {rows} rows to {table}"),
                    false => format!("updated {rows} rows in {table}"),
                };
                format!("→ {model:<width$}  {what}  {}", duration(*elapsed))
            }
            Event::NotPublished { model, why } => {
                format!("- {model:<width$}  not published: {why}")
            }
            Event::Tested { text, .. } => text.clone()?,
            Event::NoTests { why } => why.clone(),
            // The command's error says how many failed.
            Event::TestsFinished(counts) if counts.failed > 0 => return None,
            Event::TestsFinished(counts) if counts.ran() == 0 => "no tests defined".to_string(),
            Event::TestsFinished(counts) => {
                format!("all {} tests passed{}", counts.ran(), counts.warnings())
            }
            Event::RunFinished {
                built,
                skipped,
                elapsed,
                tests,
            } => {
                let summary = summary(built, *skipped, *elapsed);
                match tests {
                    Some(counts) => format!("{}\n{summary}", counts.of_run()),
                    None => summary,
                }
            }
            Event::Compacted(compaction) => compaction.line(),
            Event::RolledBack {
                model,
                snapshot,
                published,
            } => {
                let line = format!("rolled back {model} to snapshot {snapshot}");
                match published {
                    Some(table) => format!(
                        "{line}\nthe published table {table} is not changed; the next \
                         `pqflow run` publishes {model} again"
                    ),
                    None => line,
                }
            }
            Event::Renamed { from, to } => format!("renamed {from} to {to}"),
            Event::Removed { model, what, at } => {
                format!("removed {} {at} of {model}", what.as_str())
            }
            Event::Watching => "watching for changes (Ctrl-C to stop)".to_string(),
        };
        Some(Line::Out(text))
    }
}

impl Compaction {
    /// `✓ name  3 -> 1 files  75 rows`, or `- name  nothing to compact (why)`.
    pub fn line(&self) -> String {
        match self {
            Self::Compacted {
                name,
                files_before,
                files_after,
                rows,
            } => format!(
                "✓ {name}  {files_before} -> {files_after} files  {} rows",
                thousands(*rows)
            ),
            Self::Skipped { name, reason } => format!("- {name}  nothing to compact ({reason})"),
        }
    }
}

/// `amount not_null 2, status accepted_values 1`.
pub(crate) fn failed_checks(checks: &BTreeMap<String, u64>) -> String {
    let counts = checks
        .iter()
        .map(|(check, rows)| format!("{check} {}", thousands(*rows)));
    counts.collect::<Vec<_>>().join(", ")
}

/// `- name  up to date`, for a model `run` did not rebuild.
pub fn skipped_line(name: &str, name_width: usize) -> String {
    format!("- {name:<name_width$}  up to date")
}

/// `done: 3 models, 99,006 rows written, 2.0 MB, 0.19s`, plus `, 2 skipped`
/// when models were up to date.
pub fn summary(stats: &[ModelStats], skipped: usize, elapsed: Duration) -> String {
    let rows: u64 = stats.iter().map(|s| s.rows_written).sum();
    let bytes: u64 = stats.iter().map(|s| s.bytes).sum();
    let models = if stats.len() == 1 { "model" } else { "models" };
    let skipped = match skipped {
        0 => String::new(),
        n => format!(", {n} skipped"),
    };
    format!(
        "done: {} {models}, {} rows written, {}, {}{skipped}",
        stats.len(),
        thousands(rows),
        human_bytes(bytes),
        duration(elapsed)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(view: bool, rows: u64, bytes: u64) -> ModelStats {
        ModelStats {
            name: "v".into(),
            location: "out/v.parquet".into(),
            rows_written: rows,
            total_rows: None,
            bytes,
            elapsed: Duration::from_millis(12),
            view,
            partitions: None,
            refresh: None,
            cluster: false,
        }
    }

    #[test]
    fn view_line_has_no_rows_size_or_path() {
        let line = stats(true, 0, 0).line(4);
        assert!(line.starts_with("✓ v   "), "{line}");
        assert!(line.contains("view") && line.ends_with("12ms"), "{line}");
        assert!(!line.contains("rows") && !line.contains(" B") && !line.contains("->"));
    }

    #[test]
    fn summary_counts_a_view_as_a_model() {
        let all = [stats(false, 5, 2048), stats(true, 0, 0)];
        assert!(summary(&all, 0, Duration::from_secs(2)).starts_with("done: 2 models, 5 rows"));
    }

    #[test]
    fn summary_reports_skipped_models_only_when_there_are_some() {
        let none = summary(&[], 0, Duration::from_millis(5));
        assert_eq!(none, "done: 0 models, 0 rows written, 0 B, 5ms");
        assert!(summary(&[], 2, Duration::from_millis(5)).ends_with("5ms, 2 skipped"));
    }

    #[test]
    fn skipped_line_is_aligned_with_the_model_lines() {
        assert_eq!(skipped_line("a", 4), "- a     up to date");
    }

    #[test]
    fn lines_align_with_the_longest_model_of_the_run() {
        let lines = Lines::default();
        let up_to_date = Event::UpToDate { model: "a".into() };
        let out = |text: &str| Some(Line::Out(text.to_string()));
        assert_eq!(lines.line(&up_to_date), out("- a  up to date"));
        let started = Event::RunStarted {
            run_id: "7".into(),
            models: vec!["a".into(), "long".into()],
        };
        assert_eq!(lines.line(&started), out("run id: 7"));
        assert_eq!(lines.line(&up_to_date), out("- a     up to date"));
    }

    #[test]
    fn warnings_and_errors_go_to_stderr() {
        let lines = Lines::default();
        let err = |text: &str| Some(Line::Err(text.to_string()));
        let warning = Event::Warning("look".into());
        assert_eq!(lines.line(&warning), err("warning: look"));
        let failed = Event::RunFailed { error: "no".into() };
        assert_eq!(lines.line(&failed), err("error: no"));
    }

    #[test]
    fn counts_of_tests_are_named_when_there_are_any() {
        let counts = |passed, warned, failed, not_run| TestCounts {
            passed,
            warned,
            failed,
            not_run,
        };
        assert_eq!(counts(0, 0, 0, 0).of_run(), "no tests selected");
        assert_eq!(counts(4, 1, 0, 0).of_run(), "tests: 4 passed, 1 warning");
        let all = "tests: 1 passed, 2 warnings, 3 failed, 4 not run";
        assert_eq!(counts(1, 2, 3, 4).of_run(), all);
        let lines = Lines::default();
        let finished = |counts| lines.line(&Event::TestsFinished(counts));
        let passed = Line::Out("all 3 tests passed, 1 warning".to_string());
        assert_eq!(finished(counts(2, 1, 0, 0)), Some(passed));
        assert_eq!(finished(counts(2, 0, 1, 0)), None);
        let none = Line::Out("no tests defined".to_string());
        assert_eq!(finished(counts(0, 0, 0, 0)), Some(none));
    }
}
