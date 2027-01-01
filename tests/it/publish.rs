//! `publish`: copying a model's output into a Postgres table. Tests that need
//! a server are ignored by default: `dev/run postgres` starts it and runs them.

use crate::common::TempProject;
use std::process::{Command, Output};

const HOST: &str = "postgres://bob:hunter2@db.example:5432/shop";

fn cli(p: &TempProject, connection: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .env("BI_DB_URL", connection)
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// A project with a CSV source `t` and the model `m`, whose settings are `model`.
fn project(model: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/t.csv", "id,n\n1,10\n2,20\n");
    config(&p, model);
    p.write("models/m.sql", sql);
    p
}

fn config(p: &TempProject, rest: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n{rest}"),
    );
}

fn publish_to(table: &str) -> String {
    format!(
        "publish = {{ type = \"postgres\", connection = \"${{BI_DB_URL}}\", table = \"{table}\" }}\n"
    )
}

fn load_error(rest: &str) -> String {
    let p = project(rest, "SELECT * FROM t");
    p.write("models/n.sql", "SELECT * FROM t");
    let o = cli(&p, HOST, &["dag"]);
    assert!(!o.status.success(), "{rest} loaded");
    let text = text(&o);
    assert!(!text.contains("hunter2") && !text.contains("bob"), "{text}");
    text
}

#[test]
fn bad_settings_are_load_errors_that_name_the_model() {
    for (publish, wants) in [
        ("\"postgres://bob:hunter2@h/d\"", "must look like"),
        (
            "{ type = \"cassandra\", connection = \"${BI_DB_URL}\", table = \"a\" }",
            "type must be",
        ),
        (
            "{ type = \"postgres\", connection = \"${BI_DB_URL}\" }",
            "needs a table",
        ),
        (
            "{ type = \"postgres\", table = \"a\" }",
            "needs a connection",
        ),
        (
            "{ type = \"postgres\", connection = \"${BI_DB_URL}\", table = \"a; b\" }",
            "must be an identifier",
        ),
        (
            "{ type = \"postgres\", connection = \"${BI_DB_URL}\", table = \"a\", mode = 1 }",
            "unknown key 'mode'",
        ),
        (
            "{ type = \"postgres\", connection = \"mysql://bob:hunter2@h/d\", table = \"a\" }",
            "connection must look like",
        ),
        (
            "{ type = \"postgres\", connection = \"postgres://bob:hunter2${@h/d\", table = \"a\" }",
            "has a ${",
        ),
    ] {
        let e = load_error(&format!("[models.m]\npublish = {publish}\n"));
        assert!(
            e.contains("model 'm'") && e.contains(wants),
            "{publish}: {e}"
        );
    }
}

#[test]
fn publish_is_refused_in_a_model_header() {
    let p = project("", "-- pqflow: publish=bi.m\nSELECT * FROM t");
    let e = text(&cli(&p, HOST, &["dag"]));
    assert!(e.contains("only in pqflow.toml"), "{e}");
}

#[test]
fn a_password_written_in_the_file_is_warned_about() {
    let p = project(
        &format!(
            "[models.m]\npublish = {{ type = \"postgres\", connection = \"{HOST}\", table = \"a\" }}\n"
        ),
        "SELECT * FROM t",
    );
    let o = text(&cli(&p, "", &["dag"]));
    assert!(
        o.contains("model 'm': the publish connection has a password"),
        "{o}"
    );
    assert!(!o.contains("hunter2"), "{o}");
}

/// The default port and schema are filled in, and the login does not matter.
#[test]
fn two_models_cannot_publish_to_one_table() {
    let e = load_error(
        "[models.m]\npublish = { type = \"postgres\", connection = \"${BI_DB_URL}\", table = \"a\" }\n\
         [models.n]\npublish = { type = \"postgres\", connection = \"postgres://al@DB.example/shop\", table = \"public.a\" }\n",
    );
    assert!(e.contains("models 'm' and 'n' both publish"), "{e}");
}

#[test]
fn a_model_cannot_publish_to_a_source() {
    let e = load_error(
        "s = { type = \"postgres\", connection = \"postgres://al@db.example/shop\", table = \"a\" }\n\
         [models.m]\npublish = { type = \"postgres\", connection = \"${BI_DB_URL}\", table = \"public.a\" }\n",
    );
    assert!(e.contains("which is source 's'"), "{e}");
}

/// However the same table is written: the schema of one named without any, the case where the
/// database ignores it, the login and the default port.
#[test]
fn a_model_cannot_publish_to_a_source_of_any_type() {
    for (kind, source, table, publish, same) in [
        (
            "mysql",
            "mysql://al@db/shop",
            "a",
            "mysql://bob@DB:3306/other",
            "shop.a",
        ),
        (
            "mssql",
            "mssql://al@db/shop",
            "A",
            "mssql://bob@db:1433/shop",
            "dbo.a",
        ),
        (
            "oracle",
            "oracle://al@db/shop",
            "A",
            "oracle://bob@db/shop",
            "al.a",
        ),
        (
            "clickhouse",
            "clickhouse://al@db/shop",
            "a",
            "clickhouse://bob@DB:8443/other",
            "shop.a",
        ),
        (
            "mongodb",
            "mongodb://al:pw@db:27017/shop?tls=false",
            "a",
            "mongodb://DB:27017/shop",
            "a",
        ),
        ("sqlite", "data/shop.db", "A", "./data/shop.db", "main.a"),
        ("duckdb", "data/shop.db", "A", "./data/shop.db", "main.a"),
    ] {
        let e = load_error(&format!(
            "s = {{ type = \"{kind}\", connection = \"{source}\", table = \"{table}\" }}\n\
             [models.m]\npublish = {{ type = \"{kind}\", connection = \"{publish}\", table = \"{same}\" }}\n"
        ));
        assert!(e.contains("which is source 's'"), "{kind}: {e}");
    }
}

/// DuckDB can't write to a file that a source keeps open; SQLite can.
#[test]
fn only_duckdb_needs_a_file_that_no_source_reads() {
    let config = |kind| {
        format!(
            "s = {{ type = \"{kind}\", connection = \"data/shop.db\", table = \"a\" }}\n\
             [models.m]\npublish = {{ type = \"{kind}\", connection = \"data/shop.db\", table = \"b\" }}\n"
        )
    };
    let e = load_error(&config("duckdb"));
    assert!(
        e.contains("model 'm'") && e.contains("the file of source 's'"),
        "{e}"
    );
    let p = project(&config("sqlite"), "SELECT * FROM t");
    let o = cli(&p, HOST, &["dag"]);
    assert!(o.status.success(), "{}", text(&o));
}

/// Every type is known in every build; publishing with it stops before anything is built.
#[test]
fn a_build_without_a_database_names_its_feature() {
    let missing: &[(&str, &str)] = &[
        #[cfg(not(feature = "mysql"))]
        ("mysql", "mysql://bob:hunter2@h/d"),
        #[cfg(not(feature = "clickhouse"))]
        ("clickhouse", "clickhouse://bob:hunter2@h/d"),
        #[cfg(not(feature = "mongodb"))]
        ("mongodb", "mongodb://bob:hunter2@h/d"),
        #[cfg(not(feature = "sqlite"))]
        ("sqlite", "data/bi.db"),
        #[cfg(not(feature = "duckdb"))]
        ("duckdb", "data/bi.db"),
        #[cfg(not(feature = "mssql"))]
        ("mssql", "mssql://bob:hunter2@h/d"),
        #[cfg(not(feature = "oracle"))]
        ("oracle", "oracle://bob:hunter2@h/d"),
    ];
    for (kind, connection) in missing {
        let publish = publish_to("m").replace("postgres", kind);
        let p = project(&format!("[models.m]\n{publish}"), "SELECT * FROM t");
        let o = cli(&p, connection, &["run"]);
        let e = text(&o);
        assert!(!o.status.success(), "{kind}: {e}");
        assert!(e.contains(&format!("--features {kind}")), "{kind}: {e}");
        assert!(!p.path().join("out/m.parquet").exists(), "{kind}");
    }
}

#[test]
fn the_catalog_shows_the_table_and_not_the_connection() {
    let p = project(
        &format!("[models.m]\n{}", publish_to("bi.m")),
        "SELECT * FROM t",
    );
    let o = cli(&p, HOST, &["catalog"]);
    let out = text(&o);
    assert!(o.status.success(), "{out}");
    let json: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        json["models"][0]["settings"]["publish"],
        serde_json::json!({"type": "postgres", "table": "bi.m"})
    );
    for secret in ["hunter2", "bob", "db.example"] {
        assert!(!out.contains(secret), "{out}");
    }
}

#[cfg(not(feature = "postgres"))]
#[test]
fn a_build_without_postgres_fails_before_building_anything() {
    let p = project(
        &format!("[models.m]\n{}", publish_to("bi.m")),
        "SELECT * FROM t",
    );
    let o = cli(&p, HOST, &["run"]);
    let e = text(&o);
    assert!(!o.status.success());
    assert!(
        e.contains("model 'm'") && e.contains("--features postgres"),
        "{e}"
    );
    assert!(!p.path().join("out/m.parquet").exists());
}

/// Nothing listens there: the output is kept and a model that reads it builds.
#[cfg(feature = "postgres")]
#[test]
fn a_failed_publish_keeps_the_output_and_hides_the_login() {
    let p = project(
        &format!("[models.m]\n{}", publish_to("bi.m")),
        "SELECT * FROM t",
    );
    p.write("models/reader.sql", "SELECT * FROM m");
    let results = p.path().join("results.json");
    let o = cli(
        &p,
        "postgres://bob:hunter2@127.0.0.1:1/shop",
        &["run", "--results", results.to_str().unwrap()],
    );
    let e = text(&o);
    assert!(!o.status.success(), "{e}");
    assert!(e.contains("publishing model 'm' to the table bi.m"), "{e}");
    assert!(p.path().join("out/m.parquet").exists());
    assert!(p.path().join("out/reader.parquet").exists());
    let json = std::fs::read_to_string(results).unwrap();
    let state = std::fs::read_to_string(p.path().join("out/.pqflow-state.toml")).unwrap();
    for text in [&e, &json, &state] {
        assert!(!text.contains("hunter2") && !text.contains("bob"), "{text}");
    }
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(json["models"][0]["status"], "failed");
    assert_eq!(json["models"][0]["rows"], 2);
    assert_eq!(json["models"][1]["status"], "built");
}

#[cfg(feature = "postgres")]
mod server {
    use super::*;
    use crate::common::postgres::Postgres as Db;
    use datafusion::prelude::SessionContext;
    use pqflow::connector::{testing, Opening, Settings};
    use pqflow::internals::built_in;
    use std::time::Duration;

    fn url() -> String {
        std::env::var("PQFLOW_POSTGRES_PUBLISH_URL").expect("set by scripts/db-test.sh")
    }

    /// Those that `connector::testing` has for a connector of anybody.
    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn passes_the_checks_for_connectors() {
        let db = Db::connect(&url()).await;
        db.exec("DROP TABLE IF EXISTS bi.checked").await;
        let connectors = built_in();
        let settings = format!("connection = {:?}\ntable = \"bi.checked\"", url());
        let settings = Settings::from_toml("a test", &settings).unwrap();
        let to = connectors.destinations().find(|to| to.name() == "postgres");
        let to = to.unwrap().parse(&settings).unwrap();
        let from = connectors
            .sources()
            .find(|from| from.name() == "postgres")
            .unwrap()
            .parse(&settings)
            .unwrap();
        let here = std::path::Path::new(".");
        let read = || async {
            let table = from.open(Opening::new("checked", here)).await?;
            let rows = SessionContext::new().read_table(table)?.collect().await?;
            Ok(rows)
        };
        testing::destination(&*to, here, read).await.unwrap();

        db.exec(
            "DROP TABLE bi.checked; CREATE TABLE bi.checked AS SELECT * FROM (VALUES \
             (1, 'it''s'::text, 1.5::float8, true, DATE '2026-01-05', TIMESTAMP '2026-01-05 10:00:00.5', 1.25::numeric(10, 2)), \
             (2, NULL, NULL, NULL, NULL, NULL, NULL), \
             (3, 'Å %_', -2.25, false, DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59', -7), \
             (4, 'a', 0, true, DATE '2026-01-05', TIMESTAMP '2026-01-05 00:00:00', 0)) \
             AS t(id, name, f, b, d, ts, price)",
        )
        .await;
        let rows = testing::source(&*from, here).await.unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
    }

    /// A project whose model publishes to `bi.<table>`, which does not exist yet.
    async fn start(table: &str, settings: &str, sql: &str) -> (TempProject, Db) {
        let db = Db::connect(&url()).await;
        db.exec(&format!("DROP TABLE IF EXISTS bi.{table}")).await;
        let p = project(
            &format!(
                "[models.m]\n{settings}{}",
                publish_to(&format!("bi.{table}"))
            ),
            sql,
        );
        (p, db)
    }

    fn run(p: &TempProject, args: &[&str]) -> String {
        let o = cli(p, &url(), &[&["run"], args].concat());
        assert!(o.status.success(), "{}", text(&o));
        text(&o)
    }

    fn fails(p: &TempProject) -> String {
        let o = cli(p, &url(), &["run"]);
        assert!(!o.status.success(), "{}", text(&o));
        text(&o)
    }

    const MERGE: &str =
        "materialized = \"incremental\"\nupdated_at = \"n\"\nunique_key = [\"id\"]\n";

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn creates_the_table_then_replaces_its_rows() {
        let (p, db) = start("replaced", "", "SELECT * FROM t").await;
        let o = run(&p, &[]);
        assert!(o.contains("published 2 rows to bi.replaced"), "{o}");
        assert_eq!(db.table("replaced").await, ["(1,10)", "(2,20)"]);
        let comment = db
            .rows("SELECT obj_description('bi.replaced'::regclass, 'pg_class')")
            .await;
        assert!(comment[0].starts_with("Created by pqflow for model m;"));

        p.write("data/t.csv", "id,n\n3,30\n");
        run(&p, &[]);
        assert_eq!(db.table("replaced").await, ["(3,30)"]);
        // Up to date: neither built nor published.
        let o = run(&p, &[]);
        assert!(
            o.contains("up to date") && !o.contains("bi.replaced"),
            "{o}"
        );
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn several_tables_change_together_or_not_at_all() {
        let (p, db) = start("together_m", "", "SELECT id, n FROM t").await;
        db.exec("DROP TABLE IF EXISTS bi.together_l").await;
        p.write("models/l.sql", "SELECT id, n FROM t");
        let publish = |model: &str| {
            let publish = publish_to(&format!("bi.together_{model}"));
            let publish = publish.replace(" }", ", together = \"bi\" }");
            format!("[models.{model}]\n{publish}")
        };
        config(&p, &(publish("l") + &publish("m")));
        run(&p, &[]);
        db.exec("CREATE UNIQUE INDEX together_n ON bi.together_m (n)")
            .await;
        // The first table takes these rows, and the second doesn't.
        p.write("data/t.csv", "id,n\n1,11\n2,11\n");
        let o = text(&cli(&p, &url(), &["run"]));
        assert!(o.contains("table bi.together_m"), "{o}");
        for table in ["together_l", "together_m"] {
            assert_eq!(db.table(table).await, ["(1,10)", "(2,20)"], "{o}");
        }
        p.write("data/t.csv", "id,n\n1,11\n2,21\n");
        run(&p, &[]);
        for table in ["together_l", "together_m"] {
            assert_eq!(db.table(table).await, ["(1,11)", "(2,21)"]);
        }
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn every_type_arrives_unchanged() {
        let sql = "SELECT 1 AS id, CAST('12345678901234567890.12' AS DECIMAL(38, 2)) AS amount, \
                   arrow_cast('9999-12-31T23:59:59.123456', 'Timestamp(Microsecond, None)') AS ts, \
                   arrow_cast('2026-01-05T10:00:00+02:00', 'Timestamp(Microsecond, Some(\"Europe/Stockholm\"))') AS tz, \
                   DATE '0001-01-01' AS d, true AS b, 0.1 AS f, CAST(0.1 AS REAL) AS r, \
                   'it''s \"q\", \\N {x} å' AS s, X'00ff' AS bin, TIME '08:30:00.5' AS tm, \
                   arrow_cast(18446744073709551615, 'UInt64') AS big, CAST('NaN' AS DOUBLE) AS nan, '' AS \"e E\" \
                   UNION ALL SELECT 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL";
        let (p, db) = start("types", "", sql).await;
        run(&p, &[]);
        let one = |column: &str| format!("SELECT {column}::text FROM bi.types WHERE id = 1");
        for (column, wants) in [
            ("amount", "12345678901234567890.12"),
            ("ts", "9999-12-31 23:59:59.123456"),
            ("(tz AT TIME ZONE 'UTC')", "2026-01-05 08:00:00"),
            ("d", "0001-01-01"),
            ("b", "true"),
            ("f", "0.1"),
            ("r", "0.1"),
            ("s", "it's \"q\", \\N {x} å"),
            ("bin", "\\x00ff"),
            ("tm", "08:30:00.5"),
            ("big", "18446744073709551615"),
            ("nan", "NaN"),
            ("\"e E\"", ""),
        ] {
            assert_eq!(db.rows(&one(column)).await, [wants], "{column}");
        }
        assert_eq!(
            db.rows("SELECT num_nonnulls(amount, ts, tz, d, b, f, r, s, bin, tm, big, nan, \"e E\")::text FROM bi.types WHERE id = 2").await,
            ["0"]
        );
        // The declared types match on the second publish.
        run(&p, &["--full"]);
    }

    /// Partition columns read back as text; the table has the SELECT's types.
    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn partition_columns_keep_their_types() {
        let (p, db) = start(
            "partitioned",
            "partition_by = [\"day\"]\n",
            "SELECT id, DATE '2026-01-05' + CAST(id AS INT) AS day FROM t",
        )
        .await;
        run(&p, &[]);
        assert_eq!(
            db.table("partitioned").await,
            ["(1,2026-01-06)", "(2,2026-01-07)"]
        );
        assert_eq!(
            db.rows("SELECT pg_typeof(day)::text FROM bi.partitioned LIMIT 1")
                .await,
            ["date"]
        );
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn updates_only_the_changed_rows_by_key() {
        let (p, db) = start("merged", MERGE, "SELECT * FROM t").await;
        run(&p, &[]);
        // Survives only if the row is not written again.
        db.exec("UPDATE bi.merged SET n = -1 WHERE id = 1").await;
        p.write("data/t.csv", "id,n\n1,10\n2,25\n3,30\n");
        let o = run(&p, &[]);
        assert!(o.contains("updated 2 rows in bi.merged"), "{o}");
        assert_eq!(db.table("merged").await, ["(1,-1)", "(2,25)", "(3,30)"]);

        let o = run(&p, &["--full-refresh"]);
        assert!(o.contains("published 3 rows to bi.merged"), "{o}");
        assert_eq!(db.table("merged").await, ["(1,10)", "(2,25)", "(3,30)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn appends_only_the_new_rows_without_a_key() {
        let settings = "materialized = \"incremental\"\nupdated_at = \"n\"\n";
        let (p, db) = start("appended", settings, "SELECT * FROM t").await;
        run(&p, &[]);
        // Survives only if the row is not written again.
        db.exec("UPDATE bi.appended SET n = -1 WHERE id = 1").await;
        p.write("data/t.csv", "id,n\n2,20\n3,30\n");
        let o = run(&p, &[]);
        assert!(o.contains("updated 1 rows in bi.appended"), "{o}");
        assert_eq!(db.table("appended").await, ["(1,-1)", "(2,20)", "(3,30)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn deletes_only_the_keys_that_went_away() {
        let settings = MERGE.replace("[\"id\"]", "[\"id\", \"d\"]") + "delete_missing = true\n";
        let sql = "SELECT id, n, DATE '2026-01-05' AS d FROM t";
        let (p, db) = start("deleted", &settings, sql).await;
        p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
        run(&p, &[]);
        // Survives only if the row is not written again.
        db.exec("UPDATE bi.deleted SET n = -1 WHERE id = 1").await;
        p.write("data/t.csv", "id,n\n1,10\n3,30\n");
        let o = run(&p, &[]);
        assert!(o.contains("updated 2 rows in bi.deleted"), "{o}");
        let expected = ["(1,-1,2026-01-05)", "(3,30,2026-01-05)"];
        assert_eq!(db.table("deleted").await, expected);
    }

    /// Rows a failed publish missed are not lost: the next one takes them all.
    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_missed_publish_is_followed_by_a_whole_one() {
        let (p, db) = start("missed", MERGE, "SELECT * FROM t").await;
        run(&p, &[]);
        p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n");
        let o = cli(&p, "postgres://x@127.0.0.1:1/d", &["run"]);
        assert!(!o.status.success());
        p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n4,40\n");
        let o = run(&p, &[]);
        assert!(o.contains("published 4 rows"), "{o}");
        assert_eq!(db.table("missed").await.len(), 4);

        // So is one whose table was dropped.
        db.exec("DROP TABLE bi.missed").await;
        p.write("data/t.csv", "id,n\n5,50\n");
        let o = run(&p, &[]);
        assert!(o.contains("published 5 rows"), "{o}");
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_rollback_leaves_the_table_and_the_next_run_replaces_it() {
        let settings = format!("{MERGE}keep_snapshots = 2\n");
        let (p, db) = start("rolled", &settings, "SELECT * FROM t").await;
        run(&p, &[]);
        p.write("data/t.csv", "id,n\n3,30\n");
        run(&p, &[]);
        let o = text(&cli(&p, &url(), &["rollback", "m"]));
        assert!(o.contains("bi.rolled is not changed"), "{o}");
        assert_eq!(db.table("rolled").await.len(), 3);
        p.write("data/t.csv", "id,n\n4,40\n");
        let o = run(&p, &[]);
        assert!(o.contains("published 3 rows"), "{o}");
        assert_eq!(db.table("rolled").await, ["(1,10)", "(2,20)", "(4,40)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn readers_see_the_old_rows_until_the_commit() {
        let (p, db) = start("held", "", "SELECT * FROM t").await;
        run(&p, &[]);
        // Inserts wait for the lock this test holds, after the old rows are deleted.
        db.exec(
            "CREATE OR REPLACE FUNCTION bi.wait() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_advisory_xact_lock(7301); RETURN NEW; END $$; \
             CREATE TRIGGER wait BEFORE INSERT ON bi.held FOR EACH STATEMENT EXECUTE FUNCTION bi.wait(); \
             SELECT pg_advisory_lock(7301)",
        )
        .await;
        p.write("data/t.csv", "id,n\n3,30\n");
        let reader = Db::connect(&url()).await;
        let run = tokio::task::spawn_blocking(move || run(&p, &[]));
        let waiting = "SELECT 'x'::text FROM pg_locks WHERE locktype = 'advisory' \
                       AND objid = 7301 AND NOT granted";
        for _ in 0..200 {
            if !reader.rows(waiting).await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(reader.rows(waiting).await, ["x"]);
        assert_eq!(reader.table("held").await, ["(1,10)", "(2,20)"]);
        db.exec("SELECT pg_advisory_unlock(7301)").await;
        run.await.unwrap();
        assert_eq!(reader.table("held").await, ["(3,30)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_failure_part_way_keeps_the_old_rows_and_is_retried_without_a_build() {
        let (p, db) = start("partway", "", "SELECT * FROM t").await;
        run(&p, &[]);
        db.exec(
            "CREATE OR REPLACE FUNCTION bi.refuse() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN IF NEW.id = 4 THEN RAISE EXCEPTION 'no fours'; END IF; RETURN NEW; END $$; \
             CREATE TRIGGER refuse BEFORE INSERT ON bi.partway FOR EACH ROW EXECUTE FUNCTION bi.refuse()",
        )
        .await;
        p.write("data/t.csv", "id,n\n3,30\n4,40\n");
        let e = fails(&p);
        assert!(
            e.contains("no fours") && e.contains("table bi.partway"),
            "{e}"
        );
        assert_eq!(db.table("partway").await, ["(1,10)", "(2,20)"]);

        db.exec("DROP TRIGGER refuse ON bi.partway").await;
        let o = run(&p, &[]);
        assert!(
            o.contains("up to date") && o.contains("published 2 rows"),
            "{o}"
        );
        assert_eq!(db.table("partway").await, ["(3,30)", "(4,40)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn the_table_keeps_its_rows_until_the_tests_pass() {
        let (p, db) = start("tested", "", "SELECT * FROM t").await;
        p.write("models/reader.sql", "SELECT * FROM m");
        std::fs::create_dir_all(p.path().join("data_tests")).unwrap();
        // Read with a later model, so the publish waits for a stage that isn't its own.
        p.write(
            "data_tests/small.sql",
            "SELECT m.id FROM m JOIN reader ON m.id = reader.id WHERE m.n > 25",
        );
        run(&p, &["--test"]);
        assert_eq!(db.table("tested").await, ["(1,10)", "(2,20)"]);

        p.write("data/t.csv", "id,n\n3,30\n");
        for _ in 0..2 {
            let o = cli(&p, &url(), &["run", "--test"]);
            assert!(!o.status.success(), "{}", text(&o));
            assert_eq!(db.table("tested").await, ["(1,10)", "(2,20)"]);
        }

        p.write("data_tests/small.sql", "SELECT id FROM m WHERE n > 35");
        let o = run(&p, &["--test"]);
        assert!(o.contains("up to date"), "{o}");
        assert_eq!(db.table("tested").await, ["(3,30)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_changed_table_name_publishes_without_a_build() {
        let (p, db) = start("moved_a", "", "SELECT * FROM t").await;
        db.exec("DROP TABLE IF EXISTS bi.moved_b").await;
        run(&p, &[]);
        config(&p, &format!("[models.m]\n{}", publish_to("bi.moved_b")));
        let o = run(&p, &[]);
        assert!(
            o.contains("up to date") && o.contains("to bi.moved_b"),
            "{o}"
        );
        // The old table is left alone.
        assert_eq!(db.table("moved_a").await, db.table("moved_b").await);
    }

    /// Reading back a partitioned output also plans its SELECT, so what that reads,
    /// here through a view, has to be there although every model is skipped.
    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_skipped_partitioned_model_is_published_with_its_rows() {
        let settings = "partition_by = [\"n\"]\n";
        let (p, db) = start("parted_a", settings, "SELECT id, n FROM v").await;
        db.exec("DROP TABLE IF EXISTS bi.parted_b").await;
        p.write("models/up.sql", "SELECT * FROM t");
        p.write(
            "models/v.sql",
            "-- pqflow: materialized=view\nSELECT * FROM up",
        );
        run(&p, &[]);
        config(
            &p,
            &format!("[models.m]\n{settings}{}", publish_to("bi.parted_b")),
        );
        let o = run(&p, &[]);
        assert!(
            o.contains("- m") && o.contains("published 2 rows to bi.parted_b"),
            "{o}"
        );
        assert_eq!(db.table("parted_b").await, ["(1,10)", "(2,20)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn adds_a_column_and_refuses_a_removed_or_retyped_one() {
        let (p, db) = start("shaped", "", "SELECT id, n FROM t").await;
        run(&p, &[]);
        p.write("models/m.sql", "SELECT id, 'x' AS note, n FROM t");
        run(&p, &[]);
        let before = ["(1,10,x)", "(2,20,x)"];
        assert_eq!(db.table("shaped").await, before);

        p.write("models/m.sql", "SELECT id, 'x' AS note FROM t");
        let e = fails(&p);
        assert!(
            e.contains("column 'n'") && e.contains("drop the table yourself"),
            "{e}"
        );
        p.write(
            "models/m.sql",
            "SELECT id, 'x' AS note, 1.5 AS n, 1 AS more FROM t",
        );
        let e = fails(&p);
        assert!(e.contains("column 'n' is bigint in the table but"), "{e}");
        assert_eq!(db.table("shaped").await, before);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn refuses_a_table_it_did_not_create() {
        let (p, db) = start("foreign_table", "", "SELECT * FROM t").await;
        let create = "CREATE TABLE bi.foreign_table (id bigint, n bigint); \
                      INSERT INTO bi.foreign_table VALUES (7, 7)";
        db.exec(create).await;
        let e = fails(&p);
        assert!(e.contains("was not created by pqflow"), "{e}");
        assert_eq!(db.table("foreign_table").await, ["(7,7)"]);

        db.exec(
            "COMMENT ON TABLE bi.foreign_table IS \
             'Created by pqflow for model other; its rows are replaced by every publish'",
        )
        .await;
        let e = fails(&p);
        assert!(e.contains("belongs to another model"), "{e}");
        assert_eq!(db.table("foreign_table").await, ["(7,7)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_view_is_published_on_every_run() {
        let (p, db) = start("viewed", "materialized = \"view\"\n", "SELECT * FROM t").await;
        run(&p, &[]);
        p.write("data/t.csv", "id,n\n3,30\n");
        for _ in 0..2 {
            let o = run(&p, &[]);
            assert!(o.contains("published 1 rows to bi.viewed"), "{o}");
        }
        assert_eq!(db.table("viewed").await, ["(3,30)"]);
    }

    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn a_missing_schema_is_an_error_that_names_it() {
        let p = project(
            &format!("[models.m]\n{}", publish_to("nowhere.m")),
            "SELECT * FROM t",
        );
        let e = fails(&p);
        assert!(e.contains("schema \"nowhere\" does not exist"), "{e}");
    }

    /// A model that gets another name keeps its table, and only the table of a model that is
    /// gone is dropped.
    #[tokio::test]
    #[ignore = "needs Postgres: dev/run postgres"]
    async fn tables_of_renamed_and_deleted_models() {
        let (p, db) = start("kept", "", "SELECT * FROM t").await;
        db.exec("DROP TABLE IF EXISTS bi.gone").await;
        let models = |m: &str, more: &str| {
            let m = format!("[models.{m}]\n{}{more}", publish_to("bi.kept"));
            config(&p, &m);
        };
        let pqflow = |args: &[&str]| {
            let o = cli(&p, &url(), args);
            assert!(o.status.success(), "{args:?}: {}", text(&o));
            text(&o)
        };
        models("m", &format!("[models.old]\n{}", publish_to("bi.gone")));
        p.write("models/old.sql", "SELECT * FROM t");
        run(&p, &[]);

        std::fs::remove_file(p.path().join("models/old.sql")).unwrap();
        std::fs::remove_file(p.path().join("models/m.sql")).unwrap();
        p.write("models/fresh.sql", "SELECT * FROM t");
        models("fresh", "");
        pqflow(&["rename", "m", "fresh"]);
        p.write("data/t.csv", "id,n\n3,30\n");
        run(&p, &[]);
        assert_eq!(db.table("kept").await, ["(3,30)"]);

        // Somebody has put a table of their own there.
        db.exec("ALTER TABLE bi.gone RENAME TO ours; CREATE TABLE bi.gone (id int)")
            .await;
        let o = cli(&p, &url(), &["clean", "--yes", "--tables"]);
        assert!(!o.status.success(), "{}", text(&o));
        assert!(text(&o).contains("not created by pqflow"), "{}", text(&o));
        db.exec("DROP TABLE bi.gone; ALTER TABLE bi.ours RENAME TO gone")
            .await;

        let o = pqflow(&["clean", "--yes", "--tables"]);
        assert!(o.contains("bi.gone") && !o.contains("bi.kept"), "{o}");
        let tables = "SELECT tablename::text FROM pg_tables \
                      WHERE schemaname = 'bi' AND tablename IN ('kept', 'gone')";
        assert_eq!(db.rows(tables).await, ["kept"]);
        assert!(pqflow(&["clean"]).contains("nothing is left"));
    }
}
