//! The JSON document `--results <file>` writes for `pqflow run` and `pqflow test`.
//!
//! `runner::run_recorded` fills in the models: each selected one starts as `not_run`
//! and is updated as it is skipped, built or fails, so the document also lists every
//! model that failed in a stage, while the command reports the first error. `main`
//! writes the file when the command is over, whether it succeeded or not. A project
//! that doesn't load writes no file.

use anyhow::{Context, Result};
use serde::Serialize;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelStatus {
    Built,
    Skipped,
    Failed,
    /// Built or skipped, and then one of its tests failed (`run --test`).
    TestsFailed,
    NotRun,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelResult {
    pub name: String,
    pub status: ModelStatus,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    pub elapsed_ms: Option<u64>,
    pub error: Option<String>,
    /// What the run printed about a model it built, such as rows its old SQL wrote or
    /// why it was not published.
    pub warning: Option<String>,
}

impl ModelResult {
    pub fn not_run(name: &str) -> Self {
        ModelResult {
            name: name.to_string(),
            status: ModelStatus::NotRun,
            rows: None,
            bytes: None,
            elapsed_ms: None,
            error: None,
            warning: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TestStatus {
    Passed,
    Failed,
    /// Only in `run --test`: a model it reads has not been built.
    NotRun,
}

impl TestStatus {
    pub fn from_passed(passed: bool) -> Self {
        if passed {
            TestStatus::Passed
        } else {
            TestStatus::Failed
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TestResult {
    pub kind: String,
    pub name: String,
    pub status: TestStatus,
    pub failing_rows: Option<u64>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Results {
    pub version: u32,
    pub command: &'static str,
    pub started_at: String,
    pub elapsed_ms: u64,
    pub success: bool,
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<ModelResult>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tests: Option<Vec<TestResult>>,
}

impl Results {
    fn new(
        command: &'static str,
        started_at: SystemTime,
        elapsed: Duration,
        error: Option<String>,
    ) -> Self {
        Results {
            version: 1,
            command,
            started_at: rfc3339(started_at),
            elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            success: error.is_none(),
            error,
            models: None,
            tests: None,
        }
    }

    pub fn run(
        started_at: SystemTime,
        elapsed: Duration,
        error: Option<String>,
        models: Vec<ModelResult>,
        tests: Option<Vec<TestResult>>,
    ) -> Self {
        Results {
            models: Some(models),
            tests,
            ..Self::new("run", started_at, elapsed, error)
        }
    }

    pub fn test(
        started_at: SystemTime,
        elapsed: Duration,
        error: Option<String>,
        tests: Vec<TestResult>,
    ) -> Self {
        Results {
            tests: Some(tests),
            ..Self::new("test", started_at, elapsed, error)
        }
    }
}

/// Refuse a value that can never name a file. Whether the directory exists, or
/// the path is a directory, is found when the file is written.
pub fn check_path(value: &str) -> Result<(), String> {
    if value.contains("://") {
        return Err("only a local path is supported".to_string());
    }
    let last = value
        .rsplit(['/', std::path::MAIN_SEPARATOR])
        .next()
        .unwrap_or(value);
    if last.is_empty() || last == "." || last == ".." {
        return Err("it must end in a file name".to_string());
    }
    Ok(())
}

/// `YYYY-MM-DDTHH:MM:SSZ` in UTC.
pub fn rfc3339(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX / 2));
    let (year, month, day, hour, minute, second) = crate::outputs::snapshot::utc_parts(secs);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

/// Write `results` to `path` through `<file name>.tmp` beside it, then rename
/// it into place. A missing parent directory is an error.
pub fn write(path: &Path, results: &Results) -> Result<()> {
    let mut text = serde_json::to_string_pretty(results)?;
    text.push('\n');
    let mut tmp_name = path
        .file_name()
        .with_context(|| format!("{} has no file name", path.display()))?
        .to_os_string();
    tmp_name.push(".tmp");
    let tmp = path.with_file_name(tmp_name);
    let written = std::fs::write(&tmp, text).and_then(|()| std::fs::rename(&tmp, path));
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    Ok(written?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    /// A fresh directory under the system temp dir; the caller removes it.
    fn scratch(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("pqflow-results-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn sample() -> Results {
        Results::run(at(0), Duration::from_millis(5), None, Vec::new(), None)
    }

    #[test]
    fn check_path_refuses_values_that_cannot_name_a_file() {
        for bad in [
            "",
            ".",
            "..",
            "/",
            "res/",
            "res/.",
            "res/./",
            "x.json/.",
            "dir/..",
            "a//",
            "s3://b/k.json",
        ] {
            assert!(check_path(bad).is_err(), "{bad:?}");
        }
        for good in [
            "r.json",
            "/abs/r.json",
            "./r.json",
            "../r.json",
            "a//b.json",
            ".hidden",
        ] {
            assert!(check_path(good).is_ok(), "{good:?}");
        }
    }

    #[test]
    fn rfc3339_of_the_epoch() {
        assert_eq!(rfc3339(at(0)), "1970-01-01T00:00:00Z");
    }

    #[test]
    fn rfc3339_of_a_leap_day() {
        // `date -u -r 1709210096` prints Thu Feb 29 12:34:56 UTC 2024.
        assert_eq!(rfc3339(at(1_709_210_096)), "2024-02-29T12:34:56Z");
    }

    #[test]
    fn write_replaces_an_existing_file_and_leaves_no_temp() {
        let dir = scratch("replace");
        let path = dir.join("r.json");
        std::fs::write(&path, "old").unwrap();
        write(&path, &sample()).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.starts_with("{\n  \"version\": 1,"), "{text}");
        assert!(text.ends_with("}\n"));
        assert!(!dir.join("r.json.tmp").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn failed_write_leaves_no_temp() {
        let dir = scratch("failed");
        // The target is a directory, so the rename fails after the temp file exists.
        let path = dir.join("r.json");
        std::fs::create_dir(&path).unwrap();
        assert!(write(&path, &sample()).is_err());
        assert!(!dir.join("r.json.tmp").exists());
        let missing = dir.join("no/such/r.json");
        assert!(write(&missing, &sample()).is_err());
        assert!(!dir.join("no").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
