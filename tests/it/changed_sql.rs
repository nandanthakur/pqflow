//! The warning about an incremental model whose SQL changed while its old rows stay, and the
//! one about a changed variable, which drops them.

use crate::common::{write_events, Row, TempProject};
use pqflow::internals::state::STATE_FILE;
use serde_json::Value;
use std::process::Command;

const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
const BY_DAY: &str = "-- pqflow: partition_by=day\n";
const OLD: &str = "SELECT id, ts, CAST(ts AS DATE) AS day FROM events";
const NEW: &str = "SELECT id * 100 AS id, ts, CAST(ts AS DATE) AS day FROM events";
const EVENTS: [Row; 4] = [(1, 1, "SE"), (2, 2, "NO"), (3, 3, "SE"), (4, 4, "SE")];

fn config(project: &TempProject, more: &str) {
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n{more}"),
    );
}

/// `fct` built once from EVENTS, with `header` over the SQL `OLD`.
async fn built(header: &str) -> TempProject {
    let project = TempProject::new();
    write_events(&project, &EVENTS).await;
    config(&project, "");
    project.write("models/fct.sql", &format!("{header}{OLD}"));
    assert_eq!(warnings(&project, &[]), NONE, "a first build");
    project
}

const NONE: [String; 0] = [];

/// Run with `args`; the warnings printed, which must be those in the results file.
fn warnings(project: &TempProject, args: &[&str]) -> Vec<String> {
    let (ok, warnings, stderr) = run(project, args);
    assert!(ok, "{stderr}");
    warnings
}

pub(crate) fn run(project: &TempProject, args: &[&str]) -> (bool, Vec<String>, String) {
    let results = project.path().join("results.json");
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .arg("run")
        .args(args)
        .arg("--results")
        .arg(&results)
        .output()
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    let printed: Vec<String> = stderr
        .lines()
        .filter_map(|l| l.strip_prefix("warning: "))
        .map(String::from)
        .collect();
    let doc: Value = serde_json::from_str(&std::fs::read_to_string(results).unwrap()).unwrap();
    let recorded: Vec<String> = doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["warning"].as_str().map(String::from))
        .collect();
    assert_eq!(printed, recorded);
    (out.status.success(), printed, stderr)
}

fn old_rows() -> Vec<String> {
    vec![
        "the SQL of model 'fct' has changed, but its existing rows were written by the old \
         SQL; run `pqflow run --select fct --full-refresh` to rebuild them from \
         what the source still has"
            .to_string(),
    ]
}

fn frozen_partitions() -> Vec<String> {
    vec![
        "the SQL of model 'fct' has changed, but its frozen partitions were written by the \
         old SQL; run `pqflow run --select fct --include-frozen` to rebuild them \
         from what the source still has"
            .to_string(),
    ]
}

/// The headers of the models that keep rows older than what a run rewrites.
fn keeping() -> [String; 3] {
    [
        APPEND.to_string(),
        format!("{APPEND}{BY_DAY}-- pqflow: lookback=1 days\n"),
        format!("{APPEND}-- pqflow: unique_key=id\n"),
    ]
}

/// `within` days are refreshed on every run; older partitions are frozen.
fn refresh(within: u32) -> String {
    format!(
        "{APPEND}{BY_DAY}\
         -- pqflow: refresh=[{{ within = \"{within} days\", every = \"run\" }}]\n"
    )
}

#[tokio::test]
async fn changed_sql_over_kept_rows_warns_once() {
    for header in keeping() {
        let project = built(&header).await;
        assert_eq!(warnings(&project, &[]), NONE, "{header}");
        project.write("models/fct.sql", &format!("{header}{NEW}"));
        assert_eq!(warnings(&project, &[]), old_rows(), "{header}");
        assert_eq!(warnings(&project, &[]), NONE, "{header}");
    }
}

#[tokio::test]
async fn a_run_that_rebuilds_every_row_does_not_warn() {
    for header in keeping() {
        let project = built(&header).await;
        project.write("models/fct.sql", &format!("{header}{NEW}"));
        assert_eq!(warnings(&project, &["--full-refresh"]), NONE, "{header}");

        // Without its output, the next build is a first one.
        project.write("models/fct.sql", &format!("{header}{OLD}"));
        std::fs::remove_dir_all(project.path().join("out/fct")).unwrap();
        assert_eq!(warnings(&project, &[]), NONE, "{header}");
    }
}

#[tokio::test]
async fn a_changed_variable_rebuilds_so_no_rows_are_of_the_old_sql() {
    for header in keeping() {
        let project = TempProject::new();
        write_events(&project, &EVENTS).await;
        config(&project, "[vars]\nskip = 9\n");
        project.write(
            "models/fct.sql",
            &format!("{header}{OLD} WHERE id <> $skip"),
        );
        assert_eq!(warnings(&project, &[]), NONE);
        project.write(
            "models/fct.sql",
            &format!("{header}{NEW} WHERE id <> $skip"),
        );
        let expected = "variable 'skip' of model 'fct' has changed, so its output was rebuilt \
                        from what the source still has; to keep the rows and add the new ones, \
                        set on_vars_change = \"append\"";
        assert_eq!(
            warnings(&project, &["--vars", "skip=8"]),
            [expected],
            "{header}"
        );
    }
}

#[tokio::test]
async fn a_lookback_that_reaches_every_partition_does_not_warn() {
    let header = format!("{APPEND}{BY_DAY}-- pqflow: lookback=3 days\n");
    let project = built(&header).await;
    project.write("models/fct.sql", &format!("{header}{NEW}"));
    assert_eq!(warnings(&project, &[]), NONE);
}

#[tokio::test]
async fn a_refresh_model_warns_about_its_frozen_partitions() {
    for args in [&[][..], &["--full-refresh"]] {
        let project = built(&refresh(2)).await;
        project.write("models/fct.sql", &format!("{}{NEW}", refresh(2)));
        assert_eq!(warnings(&project, args), frozen_partitions(), "{args:?}");
        assert_eq!(warnings(&project, args), NONE, "{args:?}");
    }
}

#[tokio::test]
async fn a_refresh_model_that_rebuilds_every_partition_does_not_warn() {
    let project = built(&refresh(2)).await;
    project.write("models/fct.sql", &format!("{}{NEW}", refresh(2)));
    assert_eq!(warnings(&project, &["--include-frozen"]), NONE);

    // No partition is old enough to be frozen.
    let project = built(&refresh(3)).await;
    project.write("models/fct.sql", &format!("{}{NEW}", refresh(3)));
    assert_eq!(warnings(&project, &[]), NONE);
}

#[tokio::test]
async fn full_keeps_the_old_rows_so_it_warns() {
    let project = built(APPEND).await;
    project.write("models/fct.sql", &format!("{APPEND}{NEW}"));
    assert_eq!(warnings(&project, &["--full"]), old_rows());
    assert_eq!(warnings(&project, &["--full"]), NONE);
}

#[tokio::test]
async fn a_failed_run_leaves_the_warning_to_the_next_one() {
    let project = built(APPEND).await;
    project.write("models/fct.sql", &format!("{APPEND}{NEW} WHERE nope"));
    let (ok, warned, _) = run(&project, &[]);
    assert!(!ok);
    assert_eq!(warned, NONE);
    project.write("models/fct.sql", &format!("{APPEND}{NEW}"));
    assert_eq!(warnings(&project, &[]), old_rows());
}

#[tokio::test]
async fn settings_comments_and_spacing_do_not_warn() {
    let project = built(APPEND).await;
    let spaced = OLD.replace(", ", ",\n  ");
    project.write(
        "models/fct.sql",
        &format!("{APPEND}-- pqflow: compression=zstd(3)\n-- Every event.\n{spaced} /* all */"),
    );
    assert_eq!(warnings(&project, &[]), NONE);
}

/// State written before the SQL was kept says nothing about it. It causes no build, and
/// the run that skips the model starts keeping it.
#[tokio::test]
async fn an_old_state_file_gives_no_warning_and_no_rebuild() {
    let project = built(APPEND).await;
    let path = project.path().join("out").join(STATE_FILE);
    let forget_sql = || {
        let text = std::fs::read_to_string(&path).unwrap();
        let mut state: toml::Table = text.parse().unwrap();
        assert!(state.remove("sql").is_some(), "{text}");
        std::fs::write(&path, toml::to_string(&state).unwrap()).unwrap();
    };

    forget_sql();
    project.write("models/fct.sql", &format!("{APPEND}{NEW}"));
    assert_eq!(warnings(&project, &[]), NONE);

    forget_sql();
    assert_eq!(warnings(&project, &[]), NONE);
    let doc = std::fs::read_to_string(project.path().join("results.json")).unwrap();
    assert!(doc.contains("\"skipped\""), "{doc}");
    project.write("models/fct.sql", &format!("{APPEND}{OLD}"));
    assert_eq!(warnings(&project, &[]), old_rows());
}
