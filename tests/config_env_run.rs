mod common;

use common::{write_events, TempProject};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                out.insert(path.clone(), None);
                walk(&path, out);
            } else {
                out.insert(path.clone(), Some(std::fs::read(&path).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, &mut out);
    out
}

fn pqflow(project: &TempProject, vars: &[(&str, &Path)], unset: &[&str], args: &[&str]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    cmd.arg("--project").arg(project.path()).args(args);
    for name in unset {
        cmd.env_remove(name);
    }
    for (name, value) in vars {
        cmd.env(name, value);
    }
    cmd.output().unwrap()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

async fn project(toml: &str) -> TempProject {
    let project = TempProject::new();
    project.write("pqflow.toml", toml);
    project.write("models/m.sql", "SELECT * FROM events");
    write_events(&project, &[(1, 1, "SE"), (2, 2, "DK")]).await;
    project
}

#[tokio::test]
async fn run_writes_under_the_variable() {
    let p = project(
        "output_dir = \"${CFG_RUN_WRITES_OUT}\"\n[sources]\nevents = \"data/events.parquet\"\n",
    )
    .await;
    let out_dir = TempProject::new();
    let out = pqflow(&p, &[("CFG_RUN_WRITES_OUT", out_dir.path())], &[], &["run"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(out_dir.path().join("m.parquet").is_file());
    assert!(!p.path().join("target/pqflow").exists());
}

#[tokio::test]
async fn unset_output_dir_fails_run_and_catalog_without_writing() {
    let p = project(
        "output_dir = \"${CFG_RUN_UNSET_OUT}\"\n[sources]\nevents = \"data/events.parquet\"\n",
    )
    .await;
    let before = snapshot(p.path());
    for cmd in ["run", "catalog"] {
        let out = pqflow(&p, &[], &["CFG_RUN_UNSET_OUT"], &[cmd]);
        assert!(!out.status.success(), "{cmd}");
        let message = stderr(&out);
        assert!(
            message.contains("output_dir uses ${CFG_RUN_UNSET_OUT}, which is not set"),
            "{cmd}: {message}"
        );
        assert_eq!(snapshot(p.path()), before, "{cmd} changed files");
    }
}

#[tokio::test]
async fn catalog_shows_the_expanded_source_path() {
    let p = project(
        "output_dir = \"out\"\n[sources]\nevents = { path = \"${CFG_RUN_CAT_SRC}/events.parquet\" }\n",
    )
    .await;
    let src = p.path().join("data");
    let out = pqflow(&p, &[("CFG_RUN_CAT_SRC", &src)], &[], &["catalog"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let json = String::from_utf8_lossy(&out.stdout);
    let expanded = src.join("events.parquet");
    let expanded = expanded.to_str().unwrap();
    assert!(json.contains(&expanded.replace('\\', "\\\\")), "{json}");
}

#[tokio::test]
async fn overlap_guard_sees_expanded_paths() {
    for output in ["${CFG_RUN_GUARD_SRC}", "${CFG_RUN_GUARD_SRC}/out"] {
        let p = project(&format!(
            "output_dir = \"{output}\"\n[sources]\nevents = \"${{CFG_RUN_GUARD_SRC}}\"\n"
        ))
        .await;
        let src = p.path().join("data");
        let before = snapshot(p.path());
        let out = pqflow(&p, &[("CFG_RUN_GUARD_SRC", &src)], &[], &["run"]);
        assert!(!out.status.success(), "{output}");
        let message = stderr(&out);
        assert!(message.contains("source 'events'"), "{output}: {message}");
        assert_eq!(snapshot(p.path()), before, "{output} changed files");
    }
}
