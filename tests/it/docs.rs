//! Nothing ships undocumented: every `-- pqflow:` header key is in docs/configuration.md, every
//! command and flag in docs/commands.md, and every type of source and destination in
//! docs/sources.md and docs/outputs.md. `doc_links.rs` checks the links, and `structure.rs` that
//! every module is in docs/architecture.md.

use crate::common::TempProject;
use pqflow::internals::settings::header_keys;
use std::path::Path;
use std::process::Command;

const FILE: &str = "docs/configuration.md";

/// One message per key that `text` doesn't name in backticks.
fn missing_keys(text: &str, keys: &[&str]) -> Vec<String> {
    keys.iter()
        .filter(|key| !text.contains(&format!("`{key}`")))
        .map(|key| format!("{FILE} does not name `{key}`; add it to the model settings table"))
        .collect()
}

#[test]
fn configuration_names_every_header_key() {
    assert!(!header_keys().is_empty());
    let missing = missing_keys(&read(FILE), &header_keys());
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

fn read(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// What `pqflow` prints, on either output.
fn pqflow(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .args(args)
        .output()
        .unwrap();
    String::from_utf8([out.stdout, out.stderr].concat()).unwrap()
}

/// The first words of the lines under `heading` in a help text.
fn listed<'a>(help: &'a str, heading: &str) -> Vec<&'a str> {
    help.lines()
        .skip_while(|line| *line != heading)
        .skip(1)
        .take_while(|line| !line.is_empty())
        .map(str::trim_start)
        .collect()
}

/// The names a flag goes by, such as `-s` and `--select`.
fn flag_names(line: &str) -> Vec<&str> {
    line.split([' ', ','])
        .filter(|word| !word.is_empty())
        .take_while(|word| word.starts_with('-'))
        .collect()
}

/// One message per command or flag that has no line in `text`.
fn missing_flags(text: &str, command: &str, help: &str) -> Vec<String> {
    let rows: Vec<Vec<&str>> = text
        .lines()
        .filter(|line| line.contains(&format!("`pqflow {command}")))
        .map(|line| {
            line.split(|c: char| !c.is_alphanumeric() && c != '-')
                .collect()
        })
        .collect();
    if rows.is_empty() {
        return vec![format!(
            "docs/commands.md has no line for `pqflow {command}`"
        )];
    }
    listed(help, "Options:")
        .into_iter()
        .map(flag_names)
        .filter(|names| !names.contains(&"--help"))
        .filter(|names| !rows.iter().flatten().any(|word| names.contains(word)))
        .map(|names| {
            let names = names.join(", ");
            format!("docs/commands.md has no line for `pqflow {command}` with {names}")
        })
        .collect()
}

#[test]
fn commands_page_has_every_command_and_flag() {
    let text = read("docs/commands.md");
    let help = pqflow(&["--help"]);
    let commands: Vec<&str> = listed(&help, "Commands:")
        .into_iter()
        .filter_map(|line| line.split(' ').next())
        .filter(|command| *command != "help")
        .collect();
    assert!(commands.contains(&"run"), "{help}");
    let missing: Vec<String> = commands
        .iter()
        .flat_map(|command| missing_flags(&text, command, &pqflow(&[command, "--help"])))
        .collect();
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

#[test]
fn a_command_or_flag_without_a_line_is_reported() {
    let help = "Options:\n  -s, --select <S>  Part\n      --full  All\n  -h, --help  Help\n";
    let text = "| `pqflow run -s <selector>` | Part |\n| `pqflow test --full` | |\n";
    let missing = missing_flags(text, "run", help);
    assert_eq!(
        missing,
        ["docs/commands.md has no line for `pqflow run` with --full"]
    );
    assert_eq!(missing_flags(text, "dag", help).len(), 1);
}

/// The types that the error about an unknown one lists.
fn supported_types(config: &str, before: &str) -> Vec<String> {
    let project = TempProject::new();
    std::fs::write(project.path().join("pqflow.toml"), config).unwrap();
    std::fs::write(project.path().join("models/m.sql"), "SELECT 1 AS a").unwrap();
    let error = pqflow(&["-p", project.path().to_str().unwrap(), "dag"]);
    let list = error.split(before).nth(1);
    let list = list.unwrap_or_else(|| panic!("no list of types in: {error}"));
    list.split('"')
        .skip(1)
        .step_by(2)
        .map(String::from)
        .collect()
}

#[test]
fn every_type_of_source_and_destination_is_documented() {
    let diagram = read("docs/workflow.svg");
    for (config, before, page, tile) in [
        (
            "[sources]\nx = { type = \"nope\" }\n",
            "the supported types are ",
            "docs/sources.md",
            "read",
        ),
        (
            "[sources]\n[models.m]\npublish = { type = \"nope\" }\n",
            "type must be ",
            "docs/outputs.md",
            "publish",
        ),
    ] {
        let types = supported_types(config, before);
        assert!(types.contains(&"postgres".to_string()), "{types:?}");
        let text = read(page);
        for name in types {
            assert!(
                text.contains(&format!("type = \"{name}\"")) || text.contains(&format!("`{name}`")),
                "{page} doesn't describe the type `{name}`"
            );
            assert!(
                diagram.contains(&format!("id=\"{tile}-{name}\"")),
                "docs/workflow.svg has no tile `{tile}-{name}`"
            );
        }
    }
}

/// Every key in `keys`, each in backticks, separated by commas.
fn naming(keys: &[&str]) -> String {
    keys.iter()
        .map(|key| format!("`{key}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn keys_except(skip: &str) -> Vec<&'static str> {
    header_keys()
        .into_iter()
        .filter(|key| *key != skip)
        .collect()
}

#[test]
fn missing_key_is_reported_with_its_file_and_name() {
    let text = naming(&keys_except("lookback"));
    let missing = missing_keys(&text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains(FILE), "{}", missing[0]);
    assert!(missing[0].contains("`lookback`"), "{}", missing[0]);
}

#[test]
fn complete_document_reports_nothing() {
    let text = naming(&header_keys());
    assert!(missing_keys(&text, &header_keys()).is_empty());
}

#[test]
fn prefix_of_another_key_does_not_count() {
    let text = format!("{} `partition_by_x`", naming(&keys_except("partition_by")));
    let missing = missing_keys(&text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("`partition_by`"), "{}", missing[0]);
}

#[test]
fn key_in_prose_without_backticks_does_not_count() {
    let text = format!("{} statistics", naming(&keys_except("statistics")));
    let missing = missing_keys(&text, &header_keys());
    assert_eq!(missing.len(), 1, "{missing:?}");
    assert!(missing[0].contains("`statistics`"), "{}", missing[0]);
}
