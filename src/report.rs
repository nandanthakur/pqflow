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
    /// `(rewritten, total)` partitions of a lookback model's incremental run;
    /// `None` for every other run.
    pub partitions: Option<(u64, u64)>,
}

impl ModelStats {
    /// `✓ name   97,994 rows   1.9 MB   133ms  -> path`
    pub fn line(&self, name_width: usize) -> String {
        let rows = match (self.partitions, self.total_rows) {
            (Some((rewrote, total)), _) => format!("rewrote {rewrote} of {total} partitions"),
            (None, Some(total)) => format!(
                "+{} of {} rows",
                thousands(self.rows_written),
                thousands(total)
            ),
            (None, None) => format!("{} rows", thousands(self.rows_written)),
        };
        format!(
            "✓ {:<name_width$}  {rows:>20}  {:>9}  {:>7}  -> {}",
            self.name,
            human_bytes(self.bytes),
            duration(self.elapsed),
            self.location
        )
    }
}

/// `done: 3 models, 99,006 rows written, 2.0 MB, 0.19s`
pub fn summary(stats: &[ModelStats], elapsed: Duration) -> String {
    let rows: u64 = stats.iter().map(|s| s.rows_written).sum();
    let bytes: u64 = stats.iter().map(|s| s.bytes).sum();
    let models = if stats.len() == 1 { "model" } else { "models" };
    format!(
        "done: {} {models}, {} rows written, {}, {}",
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
