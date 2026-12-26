//! How `pqflow run` prints what became of a model.

use crate::events::outcomes::Compaction;
pub use crate::events::outcomes::ModelStats;
pub use crate::util::files::disk_size;
pub use crate::util::units::{duration, human_bytes, thousands};
use std::time::Duration;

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
}
