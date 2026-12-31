//! `together` in `publish`: several models in one transaction. What each database does with it
//! is in `publish_databases.rs` and `publish.rs`; here are the settings, and what of a run keeps
//! all of the models from being published.

use crate::common::TempProject;
use pqflow::internals::load_project;

/// Models with a `publish` of these settings, by name.
fn project(models: &[(&str, &str)]) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    std::fs::create_dir_all(p.path().join("exports")).unwrap();
    p.write("data/lines.csv", "id,pieces\n1,5\n");
    let mut config = "output_dir = \"out\"\n[sources]\nlines = \"data/lines.csv\"\n".to_string();
    for (name, publish) in models {
        p.write(&format!("models/{name}.sql"), "SELECT id FROM lines");
        config.push_str(&format!("[models.{name}]\npublish = {{ {publish} }}\n"));
    }
    p.write("pqflow.toml", &config);
    p
}

fn sqlite(table: &str, more: &str) -> String {
    format!("type = \"sqlite\", connection = \"exports/bi.db\", table = \"{table}\"{more}")
}

#[test]
fn settings_that_cannot_work_are_refused() {
    let file = |path: &str| format!("type = \"file\", path = \"{path}\", together = \"bi\"");
    let (a, b) = (
        sqlite("a", ", together = \"bi\""),
        sqlite("b", ", together = \"bi\""),
    );
    let server = |password: &str| {
        format!(
            "type = \"postgres\", connection = \"postgres://u:{password}@db/shop\", \
             table = \"{password}\", together = \"bi\""
        )
    };
    for (first, second, expected) in [
        (
            file("a.csv"),
            file("b.csv"),
            "model 'a': publish: a file destination can't be written in one step with others",
        ),
        (
            a.clone(),
            b.replace("exports/", "other/"),
            "models 'a' and 'b' both have together = \"bi\" in publish, but not the same type",
        ),
        (
            a.clone(),
            server("hunter2"),
            "but not the same type and connection",
        ),
        (
            server("hunter1"),
            server("hunter2"),
            "but not the same type and connection",
        ),
        (
            a.clone(),
            sqlite("b", ""),
            "model 'a': publish: no other model has together = \"bi\"",
        ),
        (
            a.clone(),
            sqlite("b", ", together = 1"),
            "model 'b': publish: together must be a name",
        ),
    ] {
        let p = project(&[("a", &first), ("b", &second)]);
        let error = format!("{:#}", load_project(p.path()).unwrap_err());
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("hunter"), "{error}");
    }
    // The same file, written in another way.
    let p = project(&[("a", &a), ("b", &b.replace("exports/", "./exports/"))]);
    load_project(p.path()).unwrap();
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::{project, sqlite};
    use crate::common::{ids, TempProject};
    use std::process::Command;

    const TOGETHER: &str = ", together = \"bi\"";
    /// Fails for a line whose `pieces` is not a number.
    const LINES: &str = "SELECT id, CAST(pieces AS BIGINT) AS pieces FROM lines";

    fn orders_and_lines() -> TempProject {
        let models = [
            ("orders", &*sqlite("orders", TOGETHER)),
            ("order_lines", &*sqlite("lines", TOGETHER)),
        ];
        let p = project(&models);
        p.write("models/order_lines.sql", LINES);
        p
    }

    fn run(p: &TempProject, args: &[&str]) -> (bool, String) {
        let output = Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .arg("-p")
            .arg(p.path())
            .arg("run")
            .args(args)
            .output()
            .unwrap();
        let text = [output.stdout, output.stderr].concat();
        (
            output.status.success(),
            String::from_utf8_lossy(&text).into_owned(),
        )
    }

    /// The ids in a table of `exports/bi.db`.
    async fn table(p: &TempProject, table: &str) -> Vec<i64> {
        let reader = TempProject::new();
        let file = p.path().join("exports/bi.db");
        reader.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"out\"\n[sources]\n\
                 t = {{ type = \"sqlite\", connection = \"{}\", table = \"{table}\" }}\n",
                file.display()
            ),
        );
        reader.write("models/m.sql", "SELECT id FROM t ORDER BY id");
        let (ok, text) = run(&reader, &[]);
        assert!(ok, "{text}");
        ids(&reader.path().join("out/m.parquet")).await
    }

    async fn both(p: &TempProject) -> [Vec<i64>; 2] {
        [table(p, "orders").await, table(p, "lines").await]
    }

    #[tokio::test]
    async fn a_model_that_fails_keeps_the_others_from_being_published() {
        for jobs in ["1", "4"] {
            let p = orders_and_lines();
            let (ok, text) = run(&p, &["-j", jobs]);
            assert!(ok, "{text}");
            assert_eq!(both(&p).await, [[1], [1]]);

            p.write("data/lines.csv", "id,pieces\n1,5\n2,five\n");
            let (ok, text) = run(&p, &["-j", jobs]);
            assert!(!ok, "{text}");
            assert_eq!(both(&p).await, [[1], [1]], "{text}");

            p.write("data/lines.csv", "id,pieces\n1,5\n2,6\n");
            let (ok, text) = run(&p, &["-j", jobs]);
            assert!(ok, "{text}");
            assert_eq!(both(&p).await, [[1, 2], [1, 2]], "{text}");
        }
    }

    /// `order_lines` doesn't fail itself: what it reads does, so it isn't built.
    #[tokio::test]
    async fn a_model_that_is_left_out_keeps_the_others_from_being_published() {
        for jobs in ["1", "4"] {
            let p = orders_and_lines();
            p.write("models/pieces.sql", LINES);
            p.write("models/order_lines.sql", "SELECT * FROM pieces");
            let args = ["--keep-going", "-j", jobs];
            let (ok, text) = run(&p, &args);
            assert!(ok, "{text}");

            p.write("data/lines.csv", "id,pieces\n1,5\n2,five\n");
            let (ok, text) = run(&p, &args);
            assert!(!ok, "{text}");
            assert_eq!(both(&p).await, [[1], [1]], "{text}");
            let why = "published together with 'order_lines': it was not built";
            assert!(text.contains(why), "{text}");

            p.write("data/lines.csv", "id,pieces\n1,5\n2,6\n");
            let (ok, text) = run(&p, &args);
            assert!(ok, "{text}");
            assert_eq!(both(&p).await, [[1, 2], [1, 2]], "{text}");
        }
    }

    #[tokio::test]
    async fn a_test_that_fails_keeps_the_others_from_being_published() {
        for replace in ["", "replace = \"after_tests\"\n"] {
            let p = orders_and_lines();
            let config = std::fs::read_to_string(p.path().join("pqflow.toml")).unwrap();
            p.write(
                "pqflow.toml",
                &format!("{config}{replace}[tests.order_lines]\npieces = [\"not_null\"]\n"),
            );
            assert!(run(&p, &["--test"]).0);
            p.write("data/lines.csv", "id,pieces\n1,5\n2,\n");
            let (ok, text) = run(&p, &["--test"]);
            assert!(!ok);
            assert!(
                text.contains("it is published together with 'order_lines'"),
                "{text}"
            );
            assert_eq!(both(&p).await, [[1], [1]], "{text}");
            // The outputs are built, so a run without the test publishes both.
            let (ok, text) = run(&p, &[]);
            assert!(ok, "{text}");
            assert_eq!(both(&p).await, [[1, 2], [1, 2]], "{text}");
        }
    }

    #[tokio::test]
    async fn only_the_selected_models_are_waited_for() {
        let p = orders_and_lines();
        assert!(run(&p, &[]).0);
        p.write("data/lines.csv", "id,pieces\n1,5\n2,6\n");
        let (ok, text) = run(&p, &["--select", "orders"]);
        assert!(ok, "{text}");
        assert_eq!(both(&p).await, [vec![1, 2], vec![1]]);
        // The other one catches up by itself: the first table is up to date.
        let (ok, text) = run(&p, &[]);
        assert!(ok, "{text}");
        assert_eq!(text.matches("published").count(), 1, "{text}");
        assert_eq!(both(&p).await, [[1, 2], [1, 2]]);
    }

    /// A merge only sends what changed, also in a transaction with others.
    #[tokio::test]
    async fn an_incremental_model_sends_only_its_changes() {
        let p = orders_and_lines();
        let merge = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=pieces\n\
                     -- pqflow: unique_key=id\n";
        p.write("models/order_lines.sql", &format!("{merge}{LINES}"));
        assert!(run(&p, &[]).0);
        p.write("data/lines.csv", "id,pieces\n1,5\n2,6\n3,7\n");
        assert!(run(&p, &[]).0);
        p.write("data/lines.csv", "id,pieces\n1,5\n2,6\n3,7\n4,8\n");
        let (ok, text) = run(&p, &[]);
        assert!(ok, "{text}");
        assert!(text.contains("2 rows"), "{text}");
        assert_eq!(both(&p).await, [[1, 2, 3, 4], [1, 2, 3, 4]]);
    }
}
