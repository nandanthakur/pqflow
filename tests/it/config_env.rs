use crate::common::TempProject;
use pqflow::internals::built_in;
use pqflow::internals::config::{Check, Config, MemoryLimit, RawLimit, Severity, TestCheck};
use pqflow::internals::event::Events;
use pqflow::internals::ProjectFiles;
use std::env::VarError;
use std::ffi::OsString;

fn load(project: &TempProject, vars: &[(&str, &str)]) -> anyhow::Result<Config> {
    Config::load_with(
        &ProjectFiles::of(project.path()),
        &built_in(),
        |name| {
            Ok(vars
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.to_string()))
        },
        &Events::default(),
    )
}

fn project(toml: &str) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", toml);
    project
}

fn error(project: &TempProject, vars: &[(&str, &str)]) -> String {
    format!("{:#}", load(project, vars).expect_err("should fail"))
}

const SOURCES: &str = "[sources]\nevents = \"data/e.parquet\"\n";

#[test]
fn output_dir_default_applies_only_when_unset() {
    let p = project(&format!(
        "output_dir = \"${{cfg_env_out:-target/pqflow}}\"\n{SOURCES}"
    ));
    assert_eq!(load(&p, &[]).unwrap().output_dir, "target/pqflow");
    assert_eq!(
        load(&p, &[("cfg_env_out", "elsewhere")])
            .unwrap()
            .output_dir,
        "elsewhere"
    );
}

#[test]
fn unset_output_dir_names_key_and_variable() {
    let p = project(&format!("output_dir = \"${{cfg_env_unset}}\"\n{SOURCES}"));
    let message = error(&p, &[]);
    assert!(
        message.contains("output_dir uses ${cfg_env_unset}, which is not set"),
        "{message}"
    );
    assert!(message.contains("pqflow.toml"), "{message}");
}

#[test]
fn short_and_table_sources_expand() {
    let p = project(
        "[sources]\n\
         orders = \"${cfg_env_src}/orders.parquet\"\n\
         events = { path = \"${cfg_env_src}/events.parquet\", freshness = \"24h\" }\n",
    );
    let cfg = load(&p, &[("cfg_env_src", "/data")]).unwrap();
    assert_eq!(
        cfg.sources["orders"].path().unwrap(),
        "/data/orders.parquet"
    );
    assert_eq!(
        cfg.sources["events"].path().unwrap(),
        "/data/events.parquet"
    );
    assert!(cfg.sources["events"].file().unwrap().freshness.is_some());
}

#[test]
fn unset_source_variable_names_the_source() {
    for source in [
        "\"${cfg_env_nosrc}/o.parquet\"",
        "{ path = \"${cfg_env_nosrc}/o.parquet\" }",
    ] {
        let p = project(&format!("[sources]\norders = {source}\n"));
        let message = error(&p, &[]);
        assert!(message.contains("source 'orders'"), "{message}");
        assert!(message.contains("${cfg_env_nosrc}"), "{message}");
    }
}

#[test]
fn special_characters_in_a_value_change_nothing_else() {
    let value = "a\"b\nc]d";
    let text = "output_dir = \"${cfg_env_odd}\"\nkeep_snapshots = 2\n\
                [sources]\nevents = \"${cfg_env_odd}\"\nother = \"x.parquet\"\n";
    let p = project(text);
    let cfg = load(&p, &[("cfg_env_odd", value)]).unwrap();
    assert_eq!(cfg.output_dir, value);
    assert_eq!(cfg.sources["events"].path().unwrap(), value);
    assert_eq!(cfg.sources["other"].path().unwrap(), "x.parquet");
    assert_eq!(cfg.keep_snapshots, 2);
    assert_eq!(cfg.sources.len(), 2);
    assert!(cfg.tests.is_empty() && cfg.metrics.is_empty());
}

#[test]
fn other_keys_keep_dollars_as_written() {
    let p = project(
        "[sources]\nevents = \"e.parquet\"\n\
         [vars]\ncountry = \"${V} $$\"\n\
         [models.m]\nlookback = \"${N} days\"\n\
         [tests.events]\nid = [\"not_null\"]\n\
         status = [{ accepted_values = [\"${V}\"] }]\n\
         [metrics.rev]\ntable = \"${T}\"\nexpression = \"SUM(${E})\"\ndimensions = [\"${D}\"]\n\
         [unit_tests.u]\nmodel = \"${M}\"\n",
    );
    let cfg = load(&p, &[]).unwrap();
    assert_eq!(
        cfg.vars["country"],
        toml::Value::String("${V} $$".to_string())
    );
    assert_eq!(
        cfg.models.settings["m"].lookback.as_deref(),
        Some("${N} days")
    );
    assert_eq!(
        cfg.tests["events"]["status"],
        vec![TestCheck {
            check: Check::AcceptedValues(vec!["${V}".to_string()]),
            severity: Severity::Error
        }]
    );
    let metric = &cfg.metrics["rev"];
    assert_eq!(metric.table.as_deref(), Some("${T}"));
    assert_eq!(metric.expression.as_deref(), Some("SUM(${E})"));
    assert_eq!(metric.dimensions, vec!["${D}".to_string()]);
    assert_eq!(cfg.unit_tests["u"].model.as_deref(), Some("${M}"));
}

#[test]
fn memory_limits_expand() {
    let p = project(&format!(
        "memory_limit = \"${{cfg_env_mem}}\"\n{SOURCES}\
         [models.m]\nmemory_limit = \"${{cfg_env_mem}}\"\n"
    ));
    let cfg = load(&p, &[("cfg_env_mem", "512MB")]).unwrap();
    let expected = MemoryLimit::parse("512MB");
    assert_eq!(cfg.memory_limit, expected);
    let raw = cfg.models.settings["m"].memory_limit.as_ref().unwrap();
    assert!(matches!(raw, RawLimit::Text(t) if t == "512MB"), "{raw:?}");
}

#[test]
fn a_bad_expanded_limit_names_the_key_and_text() {
    let p = project(&format!("memory_limit = \"${{cfg_env_bad}}\"\n{SOURCES}"));
    let message = error(&p, &[("cfg_env_bad", "lots")]);
    assert!(message.contains("memory_limit"), "{message}");
    assert!(message.contains("lots"), "{message}");

    let p = project(&format!(
        "{SOURCES}[models.customer_revenue]\nmemory_limit = \"${{cfg_env_bad}}\"\n"
    ));
    let cfg = load(&p, &[("cfg_env_bad", "lots")]).unwrap();
    let raw = cfg.models.settings["customer_revenue"]
        .memory_limit
        .as_ref();
    assert!(
        matches!(raw, Some(RawLimit::Text(t)) if t == "lots"),
        "{raw:?}"
    );
}

#[test]
fn unset_model_limit_names_model_and_variable() {
    let p = project(&format!(
        "{SOURCES}[models.customer_revenue]\nmemory_limit = \"${{cfg_env_nomem}}\"\n"
    ));
    let message = error(&p, &[]);
    assert!(
        message.contains(
            "model 'customer_revenue' memory_limit uses ${cfg_env_nomem}, which is not set"
        ),
        "{message}"
    );
    let p = project(&format!("memory_limit = \"${{cfg_env_nomem}}\"\n{SOURCES}"));
    assert!(error(&p, &[]).contains("memory_limit uses ${cfg_env_nomem}, which is not set"));
}

#[test]
fn malformed_variables_fail_naming_the_key() {
    for bad in ["${1A}", "${A-B}", "${}", "${A"] {
        let p = project(&format!("output_dir = \"{bad}\"\n{SOURCES}"));
        let message = error(&p, &[]);
        assert!(message.contains("output_dir has "), "{bad}: {message}");
    }
}

#[test]
fn empty_results_fail_for_paths() {
    let p = project(&format!("output_dir = \"${{cfg_env_e:-}}\"\n{SOURCES}"));
    assert!(error(&p, &[]).contains("output_dir is empty"));
    let p = project("[sources]\norders = \"${cfg_env_e:-}\"\n");
    assert!(error(&p, &[]).contains("source 'orders' path is empty"));
    let p = project("[sources]\norders = { path = \"${cfg_env_e:-}\" }\n");
    assert!(error(&p, &[]).contains("source 'orders' path is empty"));
}

#[test]
fn empty_memory_limit_goes_to_the_limit_error() {
    let p = project(&format!("memory_limit = \"${{cfg_env_e:-}}\"\n{SOURCES}"));
    let message = error(&p, &[]);
    assert!(message.contains("memory_limit"), "{message}");
    assert!(message.contains("got ''"), "{message}");
}

#[test]
fn non_unicode_value_is_not_reported_as_unset() {
    let p = project(&format!("output_dir = \"${{cfg_env_uni}}\"\n{SOURCES}"));
    let err = Config::load_with(
        &ProjectFiles::of(p.path()),
        &built_in(),
        |_| Err(VarError::NotUnicode(OsString::from("x"))),
        &Events::default(),
    )
    .unwrap_err();
    let message = format!("{err:#}");
    assert!(message.contains("output_dir"), "{message}");
    assert!(message.contains("not valid Unicode"), "{message}");
    assert!(!message.contains("not set"), "{message}");
}

#[test]
fn the_legacy_order_key_still_loads() {
    let p = project(&format!("{SOURCES}[models]\norder = [\"a\", \"b\"]\n"));
    let cfg = load(&p, &[]).unwrap();
    assert!(cfg.has_legacy_order());
    assert!(cfg.models.settings.is_empty());
}

#[test]
fn non_string_values_keep_their_type_errors() {
    let p = project(&format!("memory_limit = 5\n{SOURCES}"));
    assert!(error(&p, &[]).contains("memory_limit"));
}

#[test]
fn a_syntax_error_still_names_the_file() {
    let p = project("output_dir = \n");
    assert!(error(&p, &[]).contains("pqflow.toml"));
}

#[test]
fn a_bad_unexpanded_value_names_the_file_and_source_without_a_line() {
    let p = project("[sources]\nevents = { path = \"e.parquet\", freshness = \"soon\" }\n");
    let message = error(&p, &[]);
    assert!(message.contains("pqflow.toml"), "{message}");
    assert!(message.contains("source 'events'"), "{message}");
    assert!(message.contains("freshness"), "{message}");
    assert!(!message.contains("line"), "{message}");
}
