//! This code on a project that the last release built, at the same path: the state file holds
//! hashes of absolute paths, times and sizes, so one written here as text would match nothing.
//!
//! `dev/run upgrade` has the release's image run `tests/fixtures/upgrade/` twice, the second time
//! with more events, and then `scripts/upgrade-test.sh` runs this.
#![cfg(feature = "sqlite")]

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The models that this version rebuilds once after an upgrade, although nothing of theirs changed.
/// Every user pays for each of these: add one only with the reason, here and in the release's notes.
const REBUILT_ONCE: [&str; 0] = [];

/// A view is planned on every run, and `refresh` decides for each partition.
const NEVER_SKIPPED: [&str; 2] = ["swedish", "tiers"];

/// Reads customers, which don't change. All the others read events.
const READS_CUSTOMERS: &str = "regions";

/// The rows of each table as the release left them.
const ROWS: [(&str, i64); 8] = [
    ("appended", 6),
    ("by_country", 6),
    ("latest", 5),
    ("recent", 6),
    ("regions", 2),
    ("swedish_days", 3),
    ("tiers", 6),
    ("totals", 3),
];

fn stdout_of(command: &mut Command) -> String {
    let out = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{command:?}\n{stdout}{stderr}");
    stdout
}

struct Project(PathBuf);

/// A run's output, and its account of each model.
struct Run {
    stdout: String,
    models: Vec<Value>,
}

impl Project {
    fn pqflow(&self, args: &[&str]) -> String {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
        stdout_of(command.arg("-p").arg(&self.0).args(args))
    }

    fn run(&self) -> Run {
        let results = self.0.join("results.json");
        let stdout = self.pqflow(&["run", "--results", results.to_str().unwrap()]);
        let results: Value =
            serde_json::from_str(&std::fs::read_to_string(results).unwrap()).unwrap();
        let models = results["models"].as_array().unwrap().clone();
        Run { stdout, models }
    }

    /// The totals of model `totals`, such as `SE 40`, with `options` for the query.
    fn totals(&self, options: &[&str]) -> String {
        let sql = "SELECT concat(country, ' ', amount) AS total FROM totals ORDER BY 1";
        self.pqflow(&[&["query"], options, &[sql]].concat())
    }

    /// What `sql` finds in the database that the models are published to.
    fn published(&self, sql: &str) -> String {
        let database = self.0.join("published.db");
        let mut command = Command::new("sqlite3");
        stdout_of(command.arg(database).arg(sql)).trim().to_string()
    }

    /// The run ids of the snapshots of `totals`.
    fn snapshots(&self) -> Vec<String> {
        let folder = std::fs::read_dir(self.0.join("out/.snapshots/totals")).unwrap();
        folder
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }
}

impl Run {
    fn with_status(&self, status: &str) -> Vec<&str> {
        let mut names: Vec<&str> = (self.models.iter())
            .filter(|model| model["status"] == status)
            .map(|model| model["name"].as_str().unwrap())
            .collect();
        names.sort();
        names
    }

    fn rows(&self, name: &str) -> &Value {
        let model = self.models.iter().find(|model| model["name"] == name);
        &model.unwrap()["rows"]
    }

    /// The line of a model that starts with `mark`.
    fn line(&self, mark: &str, name: &str) -> &str {
        (self.stdout.lines())
            .find(|line| line.split_whitespace().take(2).eq([mark, name]))
            .unwrap_or_else(|| panic!("no line '{mark} {name}' in\n{}", self.stdout))
    }

    fn published(&self) -> Vec<&str> {
        (self.stdout.lines())
            .filter_map(|line| line.strip_prefix("→ "))
            .map(|line| line.split_whitespace().next().unwrap())
            .collect()
    }

    /// A model whose SQL seems to have changed gets one.
    fn assert_no_warnings(&self) {
        for model in &self.models {
            assert!(model["warning"].is_null(), "{model}");
        }
    }
}

#[test]
#[ignore = "needs a project that the last release built: dev/run upgrade"]
fn a_project_of_the_last_release_runs_on() {
    let path = std::env::var("PQFLOW_UPGRADE_PROJECT").expect("dev/run upgrade");
    let project = Project(PathBuf::from(path));
    let built = project.snapshots();
    assert_eq!(built.len(), 1, "a new project, that only the release ran");

    nothing_is_rebuilt(&project);
    the_outputs_can_be_read(&project);
    a_changed_source_rebuilds_its_readers(&project);
    the_old_snapshots_can_be_used(&project, &built[0]);
}

fn nothing_is_rebuilt(project: &Project) {
    let run = project.run();
    let mut expected = [&REBUILT_ONCE[..], &NEVER_SKIPPED].concat();
    expected.sort();
    assert_eq!(
        run.with_status("built"),
        expected,
        "a new hash rebuilds these for every user; see REBUILT_ONCE\n{}",
        run.stdout
    );
    assert_eq!(run.models.len(), ROWS.len() + 1, "{}", run.stdout);
    // The fourth and fifth partitions aren't due for days, which the state says.
    let tiers = run.line("✓", "tiers");
    let unchanged = "checked 3, rewrote 0, 3 unchanged";
    assert!(tiers.contains(unchanged), "{tiers}");
    for name in run.published() {
        assert!(REBUILT_ONCE.contains(&name), "{name} was published again");
    }
    run.assert_no_warnings();
}

fn the_outputs_can_be_read(project: &Project) {
    let counts = ROWS.map(|(name, _)| {
        format!("SELECT '{name}' AS name, * FROM (SELECT COUNT(*) AS n FROM {name})")
    });
    let sql = format!(
        "SELECT concat(name, ' ', n) AS counted FROM ({})",
        counts.join(" UNION ALL ")
    );
    let found = project.pqflow(&["query", &sql]);
    for (name, rows) in ROWS {
        let counted = format!("| {name} {rows} ");
        assert!(found.contains(&counted), "{counted}:\n{found}");
    }
}

fn a_changed_source_rebuilds_its_readers(project: &Project) {
    let data = project.0.join("data");
    let events = data.join("events.csv");
    append(&events, &data.join("after_upgrade.csv"));

    let run = project.run();
    assert_eq!(run.with_status("skipped"), [READS_CUSTOMERS]);
    assert_eq!(run.with_status("built").len(), ROWS.len(), "{}", run.stdout);
    // The new event is of a new day and a new country, and not Swedish.
    for (name, rows) in ROWS {
        let expected = match name {
            READS_CUSTOMERS => continue,
            "swedish_days" => rows,
            _ => rows + 1,
        };
        assert_eq!(run.rows(name), expected, "{name}\n{}", run.stdout);
    }
    for (name, done) in [
        ("appended", "+1 of 7 rows"),
        ("recent", "rewrote 1 of 6 partitions"),
        ("tiers", "checked 4, rewrote 1, 3 unchanged"),
    ] {
        let line = run.line("✓", name);
        assert!(line.contains(done), "{line}");
    }
    // Into the table that the release made and marked as its own.
    assert_eq!(run.published(), ["latest"]);
    assert_eq!(project.published("SELECT COUNT(*) FROM latest"), "6");
    let merged = project.published("SELECT amount FROM latest WHERE id = 3");
    assert_eq!(merged, "35");
    run.assert_no_warnings();
}

fn append(file: &Path, more: &Path) {
    let text = std::fs::read_to_string(file).unwrap() + &std::fs::read_to_string(more).unwrap();
    std::fs::write(file, text).unwrap();
}

/// `first` is the output of the release's first run, and the newest snapshot that of its second.
fn the_old_snapshots_can_be_used(project: &Project, first: &str) {
    let now = project.totals(&[]);
    assert!(now.contains("SE 125") && now.contains("FI 60"), "{now}");

    let then = project.totals(&["--as-of", first]);
    assert!(then.contains("SE 40"), "{then}");

    project.pqflow(&["rollback", "totals"]);
    let restored = project.totals(&[]);
    assert!(restored.contains("SE 125"), "{restored}");
    assert!(!restored.contains("FI"), "{restored}");
}
