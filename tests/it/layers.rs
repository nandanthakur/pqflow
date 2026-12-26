//! The layers of `src/`: a module imports only its own layer and those below it, and the
//! modules of a layer don't import each other in a loop.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Lowest first. `src/lib.rs` and `src/main.rs` are above them all.
const LAYERS: [&str; 10] = [
    "util",
    "events",
    "storage",
    "project",
    "inputs",
    "connectors",
    "outputs",
    "engine",
    "describe",
    "interface",
];

/// The layers that don't know each other: a project's sources are opened through the traits in
/// `project::connector`, so a type of source needs nothing of a project.
const APART: [&str; 2] = ["inputs", "connectors"];

fn are_apart(layer: &str, other: &str) -> bool {
    APART.contains(&layer) && APART.contains(&other)
}

/// Every Rust file of `src/` but the two roots, as the path of its module (`["outputs",
/// "state"]`) and its text.
fn modules() -> Vec<(Vec<String>, String)> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut todo = vec![src.clone()];
    let mut modules = Vec::new();
    while let Some(path) = todo.pop() {
        if path.is_dir() {
            let entries = std::fs::read_dir(&path).unwrap();
            todo.extend(entries.map(|e| e.unwrap().path()));
            continue;
        }
        let module: PathBuf = path.strip_prefix(&src).unwrap().with_extension("");
        let module: Vec<String> = module
            .iter()
            .map(|part| part.to_str().unwrap().to_string())
            .collect();
        let is_root = module == ["lib"] || module == ["main"];
        if !is_root && path.extension().is_some_and(|e| e == "rs") {
            modules.push((module, std::fs::read_to_string(&path).unwrap()));
        }
    }
    modules.sort();
    modules
}

/// The paths after `crate::` in `text`, outside comments, as their first two names.
fn crate_paths(text: &str) -> BTreeSet<(String, String)> {
    let name = |text: &str| -> String {
        let end = |c: char| !c.is_alphanumeric() && c != '_';
        text.split(end).next().unwrap_or("").to_string()
    };
    text.lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(|line| line.split("crate::").skip(1))
        .map(|path| {
            let first = name(path);
            let second = path[first.len()..].strip_prefix("::").map(name);
            (first, second.unwrap_or_default())
        })
        .collect()
}

/// What is wrong with the imports of `module`, a file of the layer `module[0]`.
fn upward_imports(module: &[String], text: &str) -> Vec<String> {
    let rank = |layer: &str| LAYERS.iter().position(|l| *l == layer);
    let file = format!("src/{}.rs", module.join("/"));
    let Some(own) = rank(&module[0]) else {
        return vec![format!("{file} is in no layer")];
    };
    crate_paths(text)
        .into_iter()
        .filter_map(|(first, _)| match rank(&first) {
            Some(layer) if layer != own && are_apart(&module[0], &first) => Some(format!(
                "{file} is in `{}` and imports `{first}`; use the traits of `project::connector`",
                module[0]
            )),
            Some(layer) if layer <= own => None,
            Some(_) => Some(format!(
                "{file} is in `{}` and imports `{first}`, a higher layer",
                module[0]
            )),
            None => Some(format!(
                "{file} imports `crate::{first}`; start the path with a layer, one per `use`"
            )),
        })
        .collect()
}

/// The modules that import each other in a loop, given what each one imports.
fn in_a_loop(imports: &BTreeMap<String, BTreeSet<String>>) -> Vec<String> {
    let reaches_itself = |start: &String| {
        let mut seen = BTreeSet::new();
        let mut todo: Vec<&String> = imports[start].iter().collect();
        while let Some(next) = todo.pop() {
            if seen.insert(next) {
                todo.extend(imports.get(next).into_iter().flatten());
            }
        }
        seen.contains(start)
    };
    let looped = imports.keys().filter(|m| reaches_itself(m));
    looped.cloned().collect()
}

#[test]
fn every_import_goes_down() {
    let modules = modules();
    assert!(modules.len() > 50, "{}", modules.len());
    let wrong: Vec<String> = modules
        .iter()
        .flat_map(|(module, text)| upward_imports(module, text))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn no_modules_import_each_other_in_a_loop() {
    let mut imports: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // A submodule counts as the module of the layer that it is in.
    for (module, text) in modules().iter().filter(|(module, _)| module.len() > 1) {
        let own = module[..2].join("::");
        let paths = crate_paths(text).into_iter();
        let others = paths
            .map(|(a, b)| format!("{a}::{b}"))
            .filter(|m| *m != own);
        imports.entry(own.clone()).or_default().extend(others);
    }
    let looped = in_a_loop(&imports);
    assert!(looped.is_empty(), "{}", looped.join("\n"));
}

/// What the command line needs, another program can need too.
#[test]
fn the_command_line_uses_the_public_interface() {
    let main = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/main.rs");
    assert!(!std::fs::read_to_string(main).unwrap().contains("internals"));
}

#[test]
fn an_import_from_a_higher_layer_is_reported() {
    let module = ["outputs".to_string(), "state".to_string()];
    let text = "use crate::project::dag;\n// crate::engine::runner\nuse crate::outputs::output;\n";
    assert!(upward_imports(&module, text).is_empty());
    let wrong = upward_imports(&module, "    crate::engine::runner::run();\n");
    assert_eq!(wrong.len(), 1, "{wrong:?}");
    assert!(wrong[0].contains("src/outputs/state.rs"), "{}", wrong[0]);
    for (own, other) in [("inputs", "connectors"), ("connectors", "inputs")] {
        let module = [own.to_string(), "module".to_string()];
        let text = format!("use crate::{other}::module;\n");
        assert_eq!(upward_imports(&module, &text).len(), 1, "{own}");
    }
    // The names `lib.rs` exports would hide the layer.
    for text in ["use crate::runner;", "use crate::{project, engine};"] {
        assert_eq!(upward_imports(&module, text).len(), 1, "{text}");
    }
    assert_eq!(upward_imports(&["helpers".to_string()], "").len(), 1);
}

#[test]
fn a_loop_is_reported() {
    let imports = |pairs: &[(&str, &str)]| {
        let one = |(a, b): &(&str, &str)| (a.to_string(), BTreeSet::from([b.to_string()]));
        pairs.iter().map(one).collect::<BTreeMap<_, _>>()
    };
    assert!(in_a_loop(&imports(&[("a", "b"), ("b", "c")])).is_empty());
    let looped = in_a_loop(&imports(&[("a", "b"), ("b", "c"), ("c", "b")]));
    assert_eq!(looped, ["b", "c"]);
}
