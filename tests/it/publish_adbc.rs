//! Publishing through ADBC: what `publish_databases.rs` has no test for, as only a second table
//! that a transaction copies can fail there. `dev/run adbc` runs those that need a driver and a server.

use crate::common::TempProject;
use std::process::{Command, Output, Stdio};

const URL: &str = "postgres://bob:hunter2@db.example:5432/shop";

fn command(p: &TempProject, connection: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.env("BI_DB", connection).arg("-p").arg(p.path());
    command.args(args);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// A project whose model `m` has the rows of `data/t.csv`; `publish` are the settings after the
/// type.
fn project(publish: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/t.csv", "id,n\n1,10\n2,20\n");
    p.write("models/m.sql", sql);
    config(&p, "", publish);
    p
}

fn config(p: &TempProject, model: &str, publish: &str) {
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n[models.m]\n{model}\
             publish = {{ type = \"adbc\", {publish} }}\n"
        ),
    );
}

#[test]
fn bad_settings_are_load_errors_that_hide_the_connection() {
    for (publish, wants) in [
        ("connection = \"${BI_DB}\", table = \"a\"", "needs a driver"),
        (
            "driver = \"postgresql\", table = \"a\"",
            "needs a connection or options",
        ),
        (
            "driver = \"postgresql\", connection = \"${BI_DB}\"",
            "needs a table",
        ),
        (
            "driver = \"postgresql\", connection = \"${BI_DB}\", table = \"a\", replace = true",
            "unknown key 'replace'",
        ),
        (
            "driver = \"postgresql\", options = { password = \"${BI_DB}\" }, table = \"a\"",
            "needs a connection",
        ),
        (
            "driver = \"postgresql\", connection = \"host=h password=hunter2\", table = \"a\"",
            "must look like postgres://",
        ),
        (
            "driver = \"snowflake\", connection = \"${BI_DB}\", table = \"a\"",
            "\"snowflake\" can only be read with",
        ),
        (
            "driver = \"/opt/adbc/libadbc_driver_postgresql.so\", connection = \"${BI_DB}\", table = \"a\"",
            "given by name: \"postgresql\"",
        ),
    ] {
        let p = project(publish, "SELECT * FROM t");
        let o = command(&p, URL, &["dag"]).output().unwrap();
        let e = text(&o);
        assert!(!o.status.success(), "{publish} loaded");
        assert!(e.contains("model 'm'") && e.contains(wants), "{publish}: {e}");
        assert!(!e.contains("hunter2") && !e.contains("bob"), "{e}");
    }
}

#[test]
fn a_named_connection_can_be_published_to() {
    let p = project("table = \"a\"", "SELECT * FROM t");
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[connections.bi]\ntype = \"adbc\"\ndriver = \"postgresql\"\n\
         connection = \"${BI_DB}\"\n[sources]\nt = \"data/t.csv\"\n[models.m]\n\
         publish = { connection = \"bi\", table = \"a\" }\n",
    );
    let o = command(&p, URL, &["dag"]).output().unwrap();
    assert!(o.status.success(), "{}", text(&o));
}

#[cfg(all(feature = "adbc", feature = "postgres"))]
mod server {
    use super::*;
    use crate::common::postgres::Postgres;
    use std::time::Duration;

    /// While a test holds it, the `INSERT` of a publish waits, after the `DELETE`.
    const HELD: &str = "\
        CREATE OR REPLACE FUNCTION bi.wait_adbc() RETURNS trigger LANGUAGE plpgsql AS \
        $$ BEGIN PERFORM pg_advisory_xact_lock(7302); RETURN NULL; END $$; \
        CREATE TRIGGER held BEFORE INSERT ON bi.held FOR EACH STATEMENT \
        EXECUTE FUNCTION bi.wait_adbc();";
    const WAITING: &str = "SELECT pid::text FROM pg_locks WHERE locktype = 'advisory' \
        AND objid = 7302 AND NOT granted";

    fn url() -> String {
        std::env::var("PQFLOW_ADBC_PUBLISH_URL").expect("set by scripts/adbc-test.sh")
    }

    async fn start(table: &str, sql: &str) -> (TempProject, Postgres) {
        let db = Postgres::connect(&url()).await;
        db.exec(&format!("DROP TABLE IF EXISTS bi.{table}")).await;
        (project(&to(table), sql), db)
    }

    fn to(table: &str) -> String {
        format!("driver = \"postgresql\", connection = \"${{BI_DB}}\", table = \"bi.{table}\"")
    }

    fn run(p: &TempProject) -> String {
        let o = command(p, &url(), &["run"]).output().unwrap();
        assert!(o.status.success(), "{}", text(&o));
        text(&o)
    }

    /// The second tables of `table`.
    async fn left(db: &Postgres, table: &str) -> usize {
        let sql = "SELECT tablename::text FROM pg_tables WHERE schemaname = 'bi'";
        let start = format!("{table}__pqflow_");
        let tables = db.rows(sql).await;
        tables
            .iter()
            .filter(|name| name.starts_with(&start))
            .count()
    }

    async fn waiting(db: &Postgres) -> String {
        for _ in 0..600 {
            if let Some(pid) = db.rows(WAITING).await.pop() {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the publish never came to its INSERT");
    }

    /// Whether the connection or pqflow itself goes away between the `DELETE` and the `COMMIT`.
    #[tokio::test]
    #[ignore = "needs a driver and Postgres: dev/run adbc"]
    async fn the_old_rows_stay_when_a_publish_breaks_off_in_its_transaction() {
        let (p, db) = start("held", "SELECT * FROM t").await;
        run(&p);
        db.exec(HELD).await;
        let old = ["(1,10)", "(2,20)"];
        p.write("data/t.csv", "id,n\n3,30\n");
        for kills_pqflow in [false, true] {
            db.exec("SELECT pg_advisory_lock(7302)").await;
            let mut publish = command(&p, &url(), &["run"]).spawn().unwrap();
            let pid = waiting(&db).await;
            let reader = Postgres::connect(&url()).await;
            assert_eq!(reader.table("held").await, old);
            if kills_pqflow {
                publish.kill().unwrap();
            } else {
                db.exec(&format!("SELECT pg_terminate_backend({pid})"))
                    .await;
            }
            let o = publish.wait_with_output().unwrap();
            assert!(!o.status.success(), "{}", text(&o));
            assert!(!text(&o).contains("pqflow_writer"), "{}", text(&o));
            db.exec("SELECT pg_advisory_unlock(7302)").await;
            assert_eq!(db.table("held").await, old, "killed: {kills_pqflow}");
            assert_eq!(left(&db, "held").await, 1, "killed: {kills_pqflow}");
        }
        run(&p);
        assert_eq!(db.table("held").await, ["(3,30)"]);
        assert_eq!(left(&db, "held").await, 0);
    }

    /// The server is told of the rows before the one that can't be sent.
    #[tokio::test]
    #[ignore = "needs a driver and Postgres: dev/run adbc"]
    async fn a_value_that_cannot_be_sent_keeps_the_old_rows() {
        let sql = "SELECT id, arrow_cast(n, 'Timestamp(Millisecond, None)') AS at FROM t";
        let (p, db) = start("unsent", sql).await;
        run(&p);
        let old = db.table("unsent").await;
        let rows: String = (0..50_000).map(|i| format!("{i},{i}\n")).collect();
        p.write("data/t.csv", &format!("id,n\n{rows}7,{}\n", i64::MAX));
        let o = command(&p, &url(), &["run"]).output().unwrap();
        let e = text(&o);
        assert!(!o.status.success() && e.contains("table bi.unsent"), "{e}");
        assert!(e.contains(&i64::MAX.to_string()), "{e}");
        assert_eq!(db.table("unsent").await, old);
        assert_eq!(left(&db, "unsent").await, 0);
    }

    #[tokio::test]
    #[ignore = "needs a driver and Postgres: dev/run adbc"]
    async fn a_model_that_updates_sends_all_its_rows() {
        let (p, db) = start("updated", "SELECT * FROM t").await;
        let model = "materialized = \"incremental\"\nupdated_at = \"n\"\n\
                     unique_key = [\"id\"]\ndelete_missing = true\n";
        config(&p, model, &to("updated"));
        run(&p);
        p.write("data/t.csv", "id,n\n2,25\n3,30\n4,40\n");
        let o = run(&p);
        assert!(o.contains("published 3 rows to bi.updated"), "{o}");
        let expected = ["(2,25)", "(3,30)", "(4,40)"];
        assert_eq!(db.table("updated").await, expected);
    }

    /// PostgreSQL would cut the name of the second table to that of the first.
    #[tokio::test]
    #[ignore = "needs a driver and Postgres: dev/run adbc"]
    async fn a_table_can_have_the_longest_name() {
        let table = format!("l{}", "o".repeat(62));
        let (p, db) = start(&table, "SELECT * FROM t").await;
        run(&p);
        p.write("data/t.csv", "id,n\n3,30\n");
        run(&p);
        assert_eq!(db.table(&table).await, ["(3,30)"]);
        assert_eq!(left(&db, &table[..38]).await, 0);
    }
}
