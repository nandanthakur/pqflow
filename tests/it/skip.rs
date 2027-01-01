use crate::common::{write_events, Row, TempProject};
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::state::{State, STATE_FILE};
use pqflow::internals::watch::{step, Snapshot};
use pqflow::internals::{gen, load_project, Work};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Command;
use std::time::UNIX_EPOCH;

const TOML: &str = r#"
output_dir = "out"
[sources]
orders = "data/orders.parquet"
customers = "data/customers.parquet"
"#;

/// customers -> by_country -> summary; orders -> big_orders.
async fn project() -> TempProject {
    let project = TempProject::new();
    gen::generate(project.path(), 30, 10).await.unwrap();
    project.write("pqflow.toml", TOML);
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers GROUP BY country",
    );
    project.write("models/summary.sql", "SELECT SUM(n) AS n FROM by_country");
    project.write(
        "models/big_orders.sql",
        "SELECT * FROM orders WHERE amount > 100",
    );
    project
}

fn skipping() -> RunOptions<'static> {
    RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    }
}

/// The state as version 1 kept it: a list of files where version 2 has a hash.
fn as_version_1(project: &TempProject) -> String {
    let files = |path: &str| {
        let path = project.path().join(path);
        let meta = std::fs::metadata(&path).unwrap();
        let modified = meta.modified().unwrap().duration_since(UNIX_EPOCH).unwrap();
        let mut stamp = toml::Table::new();
        stamp.insert("secs".into(), (modified.as_secs() as i64).into());
        stamp.insert("nanos".into(), i64::from(modified.subsec_nanos()).into());
        stamp.insert("size".into(), (meta.len() as i64).into());
        let list = toml::Table::from_iter([(path.to_str().unwrap().to_string(), stamp.into())]);
        toml::Value::Table(list)
    };
    let text = std::fs::read_to_string(state_file(project)).unwrap();
    let mut state: toml::Table = text.parse().unwrap();
    state["version"] = 1.into();
    for (_, model) in state["models"].as_table_mut().unwrap() {
        let inputs = model["inputs"].as_table_mut().unwrap();
        for (name, source) in inputs["sources"].as_table_mut().unwrap() {
            source["files"] = files(&format!("data/{name}.parquet"));
        }
        for (name, model) in inputs["models"].as_table_mut().unwrap() {
            *model = files(&format!("out/{name}.parquet"));
        }
    }
    toml::to_string(&state).unwrap()
}

/// The tables built by a run, not counting views.
async fn built(
    project: &TempProject,
    options: &RunOptions<'_>,
) -> anyhow::Result<BTreeSet<String>> {
    let loaded = load_project(project.path())?;
    let stats = runner::run_with(&Work::on(&loaded), options).await?;
    Ok(stats
        .into_iter()
        .filter(|s| !s.view)
        .map(|s| s.name)
        .collect())
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|s| s.to_string()).collect()
}

fn state_file(project: &TempProject) -> PathBuf {
    project.path().join("out").join(STATE_FILE)
}

/// Overwrite `data/customers.parquet` with a file of a different size.
async fn replace_customers(project: &TempProject) {
    let other = TempProject::new();
    gen::generate(other.path(), 30, 12).await.unwrap();
    std::fs::copy(
        other.path().join("data/customers.parquet"),
        project.path().join("data/customers.parquet"),
    )
    .unwrap();
}

#[tokio::test]
async fn first_run_builds_everything_and_saves_state() {
    let project = project().await;
    let all = names(&["big_orders", "by_country", "summary"]);
    assert_eq!(built(&project, &skipping()).await.unwrap(), all);
    State::load(&state_file(&project)).expect("the state file parses");
    assert!(std::fs::read_to_string(state_file(&project))
        .unwrap()
        .contains("[models.by_country"));
}

#[tokio::test]
async fn unchanged_models_are_skipped() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    assert!(built(&project, &skipping()).await.unwrap().is_empty());
    // The skipped outputs are still there to read.
    let loaded = load_project(project.path()).unwrap();
    let ctx = runner::context_with_models(&Work::on(&loaded))
        .await
        .unwrap();
    let rows = ctx.sql("SELECT * FROM summary").await.unwrap();
    assert_eq!(rows.count().await.unwrap(), 1);
}

#[tokio::test]
async fn a_state_from_version_1_keeps_every_model_up_to_date() {
    let p = project().await;
    built(&p, &skipping()).await.unwrap();
    let saved = std::fs::read_to_string(state_file(&p)).unwrap();
    let old = as_version_1(&p);
    assert!(old.contains("nanos"), "{old}");
    std::fs::write(state_file(&p), &old).unwrap();
    assert_eq!(built(&p, &skipping()).await.unwrap(), names(&[]));

    // The next save writes the new form of every entry.
    let sql = std::fs::read_to_string(p.path().join("models/summary.sql")).unwrap();
    p.write("models/summary.sql", "SELECT MAX(n) AS n FROM by_country");
    assert_eq!(built(&p, &skipping()).await.unwrap(), names(&["summary"]));
    let new = std::fs::read_to_string(state_file(&p)).unwrap();
    assert!(!new.contains("nanos"), "{new}");
    p.write("models/summary.sql", &sql);
    assert_eq!(built(&p, &skipping()).await.unwrap(), names(&["summary"]));
    assert_eq!(std::fs::read_to_string(state_file(&p)).unwrap(), saved);
}

#[tokio::test]
async fn models_built_from_two_versions_of_a_source_are_each_compared_with_their_own() {
    let p = project().await;
    p.write("models/small.sql", "SELECT * FROM orders WHERE amount < 9");
    built(&p, &skipping()).await.unwrap();
    let orders = p.path().join("data/orders.parquet");
    let first = p.path().join("first.parquet");
    std::fs::rename(&orders, &first).unwrap();
    std::fs::copy(p.path().join("data/customers.parquet"), &orders).unwrap();
    p.write("models/small.sql", "SELECT COUNT(*) AS n FROM orders");
    let small = names(&["small"]);
    let one = RunOptions {
        selected: Some(&small),
        ..skipping()
    };
    assert_eq!(built(&p, &one).await.unwrap(), small);

    // `big_orders` still goes with the first version, `small` with the second.
    let second = p.path().join("second.parquet");
    std::fs::rename(&orders, &second).unwrap();
    std::fs::rename(&first, &orders).unwrap();
    assert_eq!(built(&p, &skipping()).await.unwrap(), small);
}

#[tokio::test]
async fn full_and_default_options_rebuild_everything() {
    let project = project().await;
    let all = names(&["big_orders", "by_country", "summary"]);
    built(&project, &skipping()).await.unwrap();
    assert_eq!(built(&project, &RunOptions::default()).await.unwrap(), all);
    let full = RunOptions {
        reset_state: true,
        ..RunOptions::default()
    };
    assert_eq!(built(&project, &full).await.unwrap(), all);
    // The state those runs wrote lets the next skipping run skip.
    assert!(built(&project, &skipping()).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_changed_source_rebuilds_its_readers_and_what_is_downstream() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    replace_customers(&project).await;
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country", "summary"])
    );
    assert!(built(&project, &skipping()).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_edited_model_rebuilds_with_what_is_downstream() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    project.write(
        "models/by_country.sql",
        "SELECT country, COUNT(*) AS n FROM customers WHERE customer_id > 1 GROUP BY country",
    );
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country", "summary"])
    );
}

#[tokio::test]
async fn changed_settings_rebuild_the_model() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();

    project.write(
        "pqflow.toml",
        &format!("{TOML}\n[models.by_country]\npartition_by = [\"country\"]\n"),
    );
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country", "summary"])
    );
    assert!(built(&project, &skipping()).await.unwrap().is_empty());

    // A setting that only changes the file layout counts too, but not for a reader. The first
    // one made a folder of the file, which isn't compared.
    project.write(
        "pqflow.toml",
        &format!(
            "{TOML}\n[models.by_country]\npartition_by = [\"country\"]\ntarget_rows_per_file = 10\n"
        ),
    );
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country"])
    );
    assert!(built(&project, &skipping()).await.unwrap().is_empty());

    // The same setting moved into the header changes the file, not the effect.
    project.write("pqflow.toml", TOML);
    project.write(
        "models/by_country.sql",
        "-- pqflow: partition_by=country\nSELECT country, COUNT(*) AS n FROM customers GROUP BY country",
    );
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country"])
    );
}

#[tokio::test]
async fn a_deleted_output_is_rebuilt() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    std::fs::remove_file(project.path().join("out/big_orders.parquet")).unwrap();
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["big_orders"])
    );

    project.write(
        "pqflow.toml",
        &format!("{TOML}\n[models.by_country]\npartition_by = [\"country\"]\n"),
    );
    built(&project, &skipping()).await.unwrap();
    std::fs::remove_dir_all(project.path().join("out/by_country")).unwrap();
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country", "summary"])
    );
}

#[tokio::test]
async fn a_changed_source_path_rebuilds_its_readers() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    let data = project.path().join("data");
    std::fs::copy(data.join("customers.parquet"), data.join("people.parquet")).unwrap();
    project.write(
        "pqflow.toml",
        &TOML.replace("data/customers.parquet", "data/people.parquet"),
    );
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country", "summary"])
    );
}

#[tokio::test]
async fn a_failed_model_loses_its_entry_and_keeps_its_output() {
    let project = project().await;
    project.write(
        "models/risky.sql",
        "SELECT CAST(country AS INT) AS n FROM customers WHERE customer_id < 0",
    );
    let all = names(&["big_orders", "by_country", "risky", "summary"]);
    assert_eq!(built(&project, &skipping()).await.unwrap(), all);
    let risky = project.path().join("out/risky.parquet");
    let before = std::fs::read(&risky).unwrap();

    // Now every row is cast, and the countries are not numbers.
    project.write(
        "models/risky.sql",
        "SELECT CAST(country AS INT) AS n FROM customers",
    );
    let err = built(&project, &skipping()).await.unwrap_err();
    assert!(format!("{err:#}").contains("risky"), "{err:#}");
    assert_eq!(std::fs::read(&risky).unwrap(), before);
    let text = std::fs::read_to_string(state_file(&project)).unwrap();
    assert!(!text.contains("models.risky"), "{text}");
    assert!(text.contains("models.big_orders"), "{text}");

    // Nothing changed, but the failed model runs (and fails) again.
    let err = built(&project, &skipping()).await.unwrap_err();
    assert!(format!("{err:#}").contains("risky"), "{err:#}");
}

/// The lines of a state file that belong to every model but `name`.
fn without(text: &str, name: &str) -> String {
    let mut current = None;
    let mut kept = String::new();
    for line in text.lines() {
        if let Some(header) = line.strip_prefix('[') {
            let header = header.trim_start_matches('[');
            current = header.strip_prefix("models.").map(|rest| {
                rest.split(['.', ']'])
                    .next()
                    .unwrap_or_default()
                    .to_string()
            });
        }
        if current.as_deref() != Some(name) {
            kept.push_str(line);
            kept.push('\n');
        }
    }
    kept
}

#[tokio::test]
async fn select_only_considers_selected_models_and_keeps_other_entries() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    let before = std::fs::read_to_string(state_file(&project)).unwrap();

    replace_customers(&project).await;
    gen::generate(project.path(), 40, 12).await.unwrap();
    let selected = names(&["big_orders"]);
    let options = RunOptions {
        selected: Some(&selected),
        ..skipping()
    };
    assert_eq!(built(&project, &options).await.unwrap(), selected);

    let after = std::fs::read_to_string(state_file(&project)).unwrap();
    assert_ne!(before, after);
    assert_eq!(
        without(&before, "big_orders"),
        without(&after, "big_orders")
    );
    // The models that were not selected still see their sources as changed.
    assert_eq!(
        built(&project, &skipping()).await.unwrap(),
        names(&["by_country", "summary"])
    );
}

#[tokio::test]
async fn unreadable_state_stops_the_run_until_full() {
    for text in ["this is not toml [", "version = 999\n"] {
        let project = project().await;
        std::fs::create_dir_all(project.path().join("out")).unwrap();
        std::fs::write(state_file(&project), text).unwrap();

        let err = built(&project, &skipping()).await.unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains(STATE_FILE), "{message}");
        assert!(message.contains("--full"), "{message}");
        assert!(!project.path().join("out/big_orders.parquet").exists());

        let full = RunOptions {
            reset_state: true,
            ..RunOptions::default()
        };
        assert_eq!(built(&project, &full).await.unwrap().len(), 3);
        State::load(&state_file(&project)).unwrap();
        assert!(built(&project, &skipping()).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn full_discards_entries_for_unselected_models() {
    let project = project().await;
    built(&project, &skipping()).await.unwrap();
    let selected = names(&["big_orders"]);
    let full = RunOptions {
        selected: Some(&selected),
        reset_state: true,
        ..RunOptions::default()
    };
    built(&project, &full).await.unwrap();
    let text = std::fs::read_to_string(state_file(&project)).unwrap();
    assert!(!text.contains("models.by_country"), "{text}");
    assert!(text.contains("models.big_orders"), "{text}");
}

#[tokio::test]
async fn views_are_never_skipped_but_what_reads_them_is() {
    let project = project().await;
    project.write(
        "models/people.sql",
        "-- pqflow: materialized=view\nSELECT * FROM customers",
    );
    project.write("models/people_n.sql", "SELECT COUNT(*) AS n FROM people");
    let loaded = load_project(project.path()).unwrap();
    let options = skipping();
    let run = || async { runner::run_with(&Work::on(&loaded), &options).await };

    let first = run().await.unwrap();
    assert!(first.iter().any(|s| s.name == "people" && s.view));
    // The view is planned again; the models that read nothing new are skipped.
    let second = run().await.unwrap();
    let ran: Vec<_> = second.iter().map(|s| (s.name.as_str(), s.view)).collect();
    assert_eq!(ran, [("people", true)]);

    replace_customers(&project).await;
    let third = run().await.unwrap();
    let ran: BTreeSet<_> = third.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(ran, ["by_country", "people", "people_n", "summary"].into());
}

#[tokio::test]
async fn watch_steps_record_state_for_the_models_they_build() {
    let project = project().await;
    let (_, result) = step(project.path(), &Snapshot::new(), 2).await;
    assert_eq!(result.unwrap().unwrap().len(), 3);
    assert!(built(&project, &skipping()).await.unwrap().is_empty());
}

fn pqflow(project: &TempProject, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
async fn the_cli_skips_unless_full() {
    let project = project().await;
    let stdout = |args: &[&str]| {
        let out = pqflow(&project, args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    assert!(!stdout(&["run"]).contains("up to date"));
    let second = stdout(&["run"]);
    assert_eq!(second.matches("up to date").count(), 3, "{second}");
    assert!(second.contains("3 skipped"), "{second}");
    assert!(!stdout(&["run", "--full"]).contains("up to date"));

    let out = pqflow(&project, &["run", "--full", "--watch"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot be used with"));
}

#[tokio::test]
async fn full_refresh_restarts_incremental_models_even_when_up_to_date() {
    let project = project().await;
    project.write(
        "models/recent.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=order_ts\nSELECT * FROM orders",
    );
    project.write("models/recent_n.sql", "SELECT COUNT(*) AS n FROM recent");
    built(&project, &skipping()).await.unwrap();
    assert!(built(&project, &skipping()).await.unwrap().is_empty());

    let loaded = load_project(project.path()).unwrap();
    let options = RunOptions {
        full_refresh: true,
        ..skipping()
    };
    let stats = runner::run_with(&Work::on(&loaded), &options)
        .await
        .unwrap();
    let recent = stats.iter().find(|s| s.name == "recent").expect("rebuilt");
    assert_eq!(recent.rows_written, 30);
    // What reads it is rebuilt too; table models that read only sources are not.
    let ran: BTreeSet<_> = stats.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(ran, ["recent", "recent_n"].into());
}

const APPEND: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                      SELECT id, ts, CAST(ts AS DATE) AS day FROM events WHERE country <> $skip";
const LOOKBACK: &str = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
                        -- pqflow: partition_by=day\n-- pqflow: lookback=3 days\n\
                        SELECT id, ts, CAST(ts AS DATE) AS day FROM events WHERE country <> $skip";
const EVENTS: [Row; 3] = [(1, 1, "SE"), (2, 2, "NO"), (3, 3, "SE")];

/// `inc` was built from EVENTS; the tables `direct` and, through a view, `via` read it.
async fn incremental(inc: &str) -> TempProject {
    let project = TempProject::new();
    write_events(&project, &EVENTS).await;
    incremental_config(&project, "none");
    project.write("models/inc.sql", inc);
    project.write(
        "models/direct.sql",
        "-- pqflow: keep_snapshots=5\nSELECT COUNT(*) AS n FROM inc",
    );
    project.write(
        "models/v.sql",
        "-- pqflow: materialized=view\nSELECT * FROM inc",
    );
    project.write("models/via.sql", "SELECT COUNT(*) AS n FROM v");
    let all = names(&["inc", "direct", "via"]);
    assert_eq!(built(&project, &skipping()).await.unwrap(), all);
    project
}

fn incremental_config(project: &TempProject, skip: &str) {
    project.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nevents = \"data/events.parquet\"\n\
             [vars]\nskip = \"{skip}\"\n"
        ),
    );
}

#[tokio::test]
async fn an_incremental_run_that_adds_nothing_skips_its_readers() {
    for inc in [APPEND, LOOKBACK] {
        let project = incremental(inc).await;
        // The same rows in a new file.
        write_events(&project, &EVENTS).await;
        let again = built(&project, &skipping()).await.unwrap();
        assert_eq!(again, names(&["inc"]), "{inc}");
        assert!(!project.path().join("out/.snapshots/direct").exists());
        // Nothing was left out: the readers are up to date.
        assert!(built(&project, &skipping()).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn an_incremental_run_that_changes_rows_rebuilds_its_readers() {
    let all = names(&["inc", "direct", "via"]);
    let added = [EVENTS[0], EVENTS[1], EVENTS[2], (4, 4, "SE")];
    let changed = [EVENTS[0], (9, 2, "NO"), EVENTS[2]];
    let removed = [EVENTS[0], EVENTS[2]];
    for (inc, rows) in [
        (APPEND, added.as_slice()),
        (LOOKBACK, added.as_slice()),
        (LOOKBACK, changed.as_slice()),
        (LOOKBACK, removed.as_slice()),
    ] {
        let project = incremental(inc).await;
        write_events(&project, rows).await;
        let again = built(&project, &skipping()).await.unwrap();
        assert_eq!(again, all, "{inc} {rows:?}");
    }
}

#[tokio::test]
async fn an_incremental_model_that_starts_again_rebuilds_its_readers() {
    let all = names(&["inc", "direct", "via"]);
    for inc in [APPEND, LOOKBACK] {
        let project = incremental(inc).await;
        let restart = RunOptions {
            full_refresh: true,
            ..skipping()
        };
        assert_eq!(built(&project, &restart).await.unwrap(), all, "{inc}");
        incremental_config(&project, "NO");
        assert_eq!(built(&project, &skipping()).await.unwrap(), all, "{inc}");
    }
}
