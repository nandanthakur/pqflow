//! Per-model run statistics and how `pqflow run` prints them.

use crate::location::Location;
use anyhow::{Context, Result};
use std::path::Path;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelStats {
    pub name: String,
    pub location: Location,
    /// Rows this run wrote.
    pub rows_written: u64,
    /// Rows in the output after an incremental append; `None` for a full build,
    /// where it equals `rows_written`.
    pub total_rows: Option<u64>,
    /// Bytes on disk, summed over every file for directory outputs.
    pub bytes: u64,
    pub elapsed: Duration,
    /// A view writes nothing; `location` is where a table would be written.
    pub view: bool,
    /// `(rewritten, total)` partitions of a lookback model's incremental run;
    /// `None` for every other run.
    pub partitions: Option<(u64, u64)>,
    /// `(checked, rewritten)` partitions of a `refresh` model's run; `None`
    /// for every other run.
    pub refresh: Option<(u64, u64)>,
    /// The SELECT ran on the cluster.
    pub cluster: bool,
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

pub fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

/// `133ms` under a second, `1.23s` above.
pub fn duration(d: Duration) -> String {
    if d < Duration::from_secs(1) {
        format!("{}ms", d.as_millis())
    } else {
        format!("{:.2}s", d.as_secs_f64())
    }
}

/// Size of a file, or of every file under a directory.
pub fn disk_size(path: &Path) -> Result<u64> {
    let meta = std::fs::metadata(path).with_context(|| format!("reading {}", path.display()))?;
    if !meta.is_dir() {
        return Ok(meta.len());
    }
    std::fs::read_dir(path)
        .with_context(|| format!("reading {}", path.display()))?
        .map(|entry| disk_size(&entry?.path()))
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(view: bool, rows: u64, bytes: u64) -> ModelStats {
        ModelStats {
            name: "v".into(),
            location: Location::Local("out/v.parquet".into()),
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
