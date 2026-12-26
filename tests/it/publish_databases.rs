//! `publish` to the databases other than Postgres, whose tests are in `publish.rs`: one set of
//! tests that each of them passes. Those that need a server are ignored by default:
//! `docker compose up -d --wait <server>`, then `scripts/db-test.sh <server>`.
#![cfg(any(
    feature = "mysql",
    feature = "sqlite",
    feature = "duckdb",
    feature = "mssql",
    feature = "oracle"
))]

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use std::process::{Command, Output};

/// A distinctive directory name, so a leaked path is easy to find.
const MARK: &str = "publish-secret-dir";

/// Every test runs in a module of each database this build has.
macro_rules! tests {
    ($($test:ident),+ $(,)?) => {
        #[cfg(feature = "sqlite")]
        mod sqlite {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $test() { super::$test("sqlite").await })+
        }
        #[cfg(feature = "duckdb")]
        mod duckdb {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $test() { super::$test("duckdb").await })+
        }
        #[cfg(feature = "mysql")]
        mod mysql {
            $(#[tokio::test(flavor = "multi_thread")]
            #[ignore = "needs MySQL: scripts/db-test.sh"]
            async fn $test() { super::$test("mysql").await })+
        }
        #[cfg(feature = "mssql")]
        mod mssql {
            $(#[tokio::test(flavor = "multi_thread")]
            #[ignore = "needs SQL Server: scripts/db-test.sh"]
            async fn $test() { super::$test("mssql").await })+
        }
        #[cfg(feature = "oracle")]
        mod oracle {
            $(#[tokio::test(flavor = "multi_thread")]
            #[ignore = "needs Oracle: scripts/db-test.sh"]
            async fn $test() { super::$test("oracle").await })+
        }
    };
}

tests!(
    creates_the_table_then_replaces_its_rows,
    every_type_arrives,
    updates_only_the_changed_rows_by_key,
    keys_differ_by_case,
    adds_a_column_and_refuses_a_removed_or_retyped_one,
    refuses_a_changed_key,
    refuses_a_table_it_did_not_create,
    a_failure_part_way_keeps_the_old_rows,
    readers_never_see_part_of_the_rows,
);

const MERGE: &str = "materialized = \"incremental\"\nupdated_at = \"n\"\nunique_key = [\"id\"]\n";

/// A project whose model `m` publishes to `table`, and the database it is in.
struct Db {
    kind: &'static str,
    p: TempProject,
    connection: String,
    /// As written in pqflow.toml.
    table: String,
}

impl Db {
    /// The table does not exist yet.
    async fn start(kind: &'static str, table: &str, settings: &str, sql: &str) -> Self {
        let p = TempProject::new();
        std::fs::create_dir_all(p.path().join("data")).unwrap();
        std::fs::create_dir_all(p.path().join(MARK)).unwrap();
        p.write("data/t.csv", "id,n\n1,10\n2,20\n");
        p.write("models/m.sql", sql);
        let (connection, table) = match kind {
            "sqlite" | "duckdb" => (format!("{MARK}/bi.db"), table.to_string()),
            "oracle" => (server_url(kind), table.to_string()),
            _ => (server_url(kind), format!("bi.{table}")),
        };
        let db = Self {
            kind,
            p,
            connection,
            table,
        };
        db.config(settings);
        match kind {
            "sqlite" | "duckdb" => {}
            "oracle" => {
                let sql = format!(
                    "BEGIN EXECUTE IMMEDIATE 'DROP TABLE {}'; EXCEPTION WHEN OTHERS THEN \
                     IF SQLCODE != -942 THEN RAISE; END IF; END;",
                    db.table
                );
                db.exec(&sql).await;
            }
            _ => db.exec(&format!("DROP TABLE IF EXISTS {}", db.table)).await,
        }
        db
    }

    fn config(&self, settings: &str) {
        let Self { kind, table, .. } = self;
        self.p.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n[models.m]\n{settings}\
                 publish = {{ type = \"{kind}\", connection = \"${{BI_DB}}\", table = \"{table}\" }}\n"
            ),
        );
    }

    fn try_run(&self, args: &[&str]) -> (bool, String) {
        let o = cli(&self.p, &self.connection, &[&["run"], args].concat());
        let text = text(&o);
        for secret in [MARK, "pq/flow", "pq%2Fflow", "pqflow_writer"] {
            assert!(!text.contains(secret), "{}: {text}", self.kind);
        }
        (o.status.success(), text)
    }

    fn run(&self, args: &[&str]) -> String {
        let (ok, text) = self.try_run(args);
        assert!(ok, "{}: {text}", self.kind);
        text
    }

    fn fails(&self) -> String {
        let (ok, text) = self.try_run(&[]);
        assert!(!ok, "{}: {text}", self.kind);
        text
    }

    /// The rows of `sql` over the table `t`, read by pqflow, as `a|b|c` with NULL as empty.
    async fn read(&self, sql: &str) -> Vec<String> {
        let reader = TempProject::new();
        let connection = match self.kind {
            "sqlite" | "duckdb" => {
                let path = self.p.path().join(&self.connection);
                path.display().to_string()
            }
            _ => self.connection.clone(),
        };
        let Self { kind, table, .. } = self;
        reader.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"out\"\n[sources]\n\
                 t = {{ type = \"{kind}\", connection = \"${{BI_DB}}\", table = \"{table}\" }}\n"
            ),
        );
        reader.write("models/m.sql", "SELECT * FROM t");
        let o = cli(&reader, &connection, &["run"]);
        assert!(o.status.success(), "{kind}: {}", text(&o));
        let ctx = SessionContext::new();
        let out = reader.path().join("out/m.parquet");
        ctx.register_parquet("t", out.to_str().unwrap(), ParquetReadOptions::default())
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
            for r in 0..batch.num_rows() {
                let row = batch.columns().iter();
                let row: Vec<String> = row.map(|c| array_value_to_string(c, r).unwrap()).collect();
                rows.push(row.join("|"));
            }
        }
        rows
    }

    async fn rows(&self) -> Vec<String> {
        self.read("SELECT id, n FROM t ORDER BY id").await
    }

    /// Runs one statement as the login that publishes, so it owns the tables.
    async fn exec(&self, sql: &str) {
        self.statement(sql, false).await;
    }

    async fn count(&self) -> u64 {
        let sql = format!("SELECT count(*) AS n FROM {}", self.table);
        self.statement(&sql, true).await
    }

    /// Runs one statement and returns the number its result has, if it has one.
    async fn statement(&self, sql: &str, counts: bool) -> u64 {
        match self.kind {
            #[cfg(feature = "sqlite")]
            "sqlite" => {
                let o = Command::new("sqlite3")
                    .args(["-cmd", ".timeout 10000"])
                    .arg(self.p.path().join(&self.connection))
                    .arg(sql)
                    .output()
                    .expect("sqlite3 must be installed");
                assert!(o.status.success(), "{}", text(&o));
                let printed = String::from_utf8(o.stdout).unwrap();
                match counts {
                    true => printed.trim().parse().unwrap(),
                    false => 0,
                }
            }
            #[cfg(feature = "duckdb")]
            "duckdb" => {
                let path = self.p.path().join(&self.connection);
                let db = ::duckdb::Connection::open(path).unwrap();
                match counts {
                    true => db.query_row(sql, [], |row| row.get(0)).unwrap(),
                    false => {
                        db.execute_batch(sql).unwrap();
                        0
                    }
                }
            }
            #[cfg(feature = "mysql")]
            "mysql" => servers::mysql(&self.connection, sql, counts).await,
            #[cfg(feature = "mssql")]
            "mssql" => servers::mssql(&self.connection, sql, counts).await,
            #[cfg(feature = "oracle")]
            "oracle" => servers::oracle(&self.connection, sql, counts),
            kind => unreachable!("{kind} is not in this build"),
        }
    }
}

fn server_url(kind: &str) -> String {
    #[cfg(feature = "mssql")]
    if kind == "mssql" {
        servers::create_mssql();
    }
    std::env::var(format!("PQFLOW_{}_PUBLISH_URL", kind.to_uppercase()))
        .expect("set by scripts/db-test.sh")
}

fn cli(p: &TempProject, connection: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .env("BI_DB", connection)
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

/// The clients of the servers.
#[cfg(any(feature = "mysql", feature = "mssql", feature = "oracle"))]
mod servers {
    use pqflow::internals::database::{Connection, DatabaseAt, DatabaseType};

    fn locate(kind: &str, url: &str) -> Connection {
        match DatabaseType::find(kind).unwrap().locate(url).unwrap() {
            DatabaseAt::Server(connection) => connection,
            _ => panic!("{kind} is a server"),
        }
    }

    #[cfg(any(feature = "mysql", feature = "mssql"))]
    async fn first_number(rows: datafusion::execution::SendableRecordBatchStream) -> u64 {
        let batches = datafusion::physical_plan::common::collect(rows)
            .await
            .unwrap();
        let text = super::array_value_to_string(batches[0].column(0), 0).unwrap();
        text.parse().unwrap()
    }

    #[cfg(feature = "mysql")]
    pub async fn mysql(url: &str, sql: &str, counts: bool) -> u64 {
        use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
        use datafusion_table_providers::sql::db_connection_pool::mysqlpool::MySQLConnectionPool;
        use datafusion_table_providers::util::secrets::to_secret_map;
        let c = locate("mysql", url);
        let params = [
            ("host", c.host),
            ("tcp_port", c.port.to_string()),
            ("user", c.user),
            ("pass", c.password.unwrap()),
            ("db", c.database),
            ("sslmode", c.sslmode.unwrap()),
        ];
        let params = params.map(|(key, value)| (key.to_string(), value));
        let pool = MySQLConnectionPool::new(to_secret_map(params.into())).await;
        let connection = pool.unwrap().connect_direct().await.unwrap();
        if counts {
            return first_number(connection.query_arrow(sql, &[], None).await.unwrap()).await;
        }
        connection.execute(sql, &[]).await.unwrap()
    }

    #[cfg(feature = "mssql")]
    async fn open_mssql(c: Connection) -> datafusion_table_providers::mssql::conn::MsSqlConnection {
        use datafusion_table_providers::sql::db_connection_pool::mssqlpool::MsSqlConnectionPool;
        use datafusion_table_providers::util::secrets::to_secret_map;
        let params = [
            ("host", c.host),
            ("port", c.port.to_string()),
            ("database", c.database),
            ("user", c.user),
            ("password", c.password.unwrap()),
            ("trust_server_certificate", "true".to_string()),
        ];
        let params = params.map(|(key, value)| (key.to_string(), value));
        let pool = MsSqlConnectionPool::new(to_secret_map(params.into())).await;
        pool.unwrap().connect_direct().await.unwrap()
    }

    #[cfg(feature = "mssql")]
    pub async fn mssql(url: &str, sql: &str, counts: bool) -> u64 {
        use datafusion_table_providers::sql::db_connection_pool::dbconnection::AsyncDbConnection;
        let connection = open_mssql(locate("mssql", url)).await;
        if counts {
            return first_number(connection.query_arrow(sql, &[], None).await.unwrap()).await;
        }
        connection.execute_raw(sql, &[]).await.unwrap()
    }

    /// Creates the database and the login that publishes, which no tool in the server's image
    /// can do.
    #[cfg(feature = "mssql")]
    pub fn create_mssql() {
        static CREATED: std::sync::Once = std::sync::Once::new();
        // A thread of its own, because the callers are inside a runtime already.
        CREATED.call_once(|| {
            let create = || {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                runtime.block_on(create_mssql_database())
            };
            std::thread::spawn(create).join().unwrap();
        });
    }

    #[cfg(feature = "mssql")]
    async fn create_mssql_database() {
        let url = std::env::var("PQFLOW_MSSQL_PUBLISH_URL").expect("set by scripts/db-test.sh");
        let writer = locate("mssql", &url);
        let admin = |database: &str| Connection {
            user: "sa".to_string(),
            password: std::env::var("PQFLOW_MSSQL_ADMIN_PASSWORD").ok(),
            database: database.to_string(),
            ..writer.clone()
        };
        let (user, database) = (&writer.user, &writer.database);
        let password = writer.password.as_ref().unwrap();
        let master = open_mssql(admin("master")).await;
        for sql in [
            format!("IF DB_ID('{database}') IS NULL CREATE DATABASE {database}"),
            format!(
                "IF SUSER_ID('{user}') IS NULL CREATE LOGIN {user} WITH PASSWORD = '{password}'"
            ),
        ] {
            master.execute_raw(&sql, &[]).await.unwrap();
        }
        let inside = open_mssql(admin(database)).await;
        for sql in [
            format!("IF USER_ID('{user}') IS NULL CREATE USER {user} FOR LOGIN {user}"),
            format!("IF SCHEMA_ID('bi') IS NULL EXEC('CREATE SCHEMA bi AUTHORIZATION {user}')"),
            format!("GRANT CREATE TABLE TO {user}"),
        ] {
            inside.execute_raw(&sql, &[]).await.unwrap();
        }
    }

    #[cfg(feature = "oracle")]
    pub fn oracle(url: &str, sql: &str, counts: bool) -> u64 {
        let c = locate("oracle", url);
        let address = format!("//{}:{}/{}", c.host, c.port, c.database);
        let db = ::oracle::Connection::connect(c.user, c.password.unwrap(), address).unwrap();
        if counts {
            return db.query_row_as::<u64>(sql, &[]).unwrap();
        }
        db.execute(sql, &[]).unwrap();
        db.commit().unwrap();
        0
    }
}

async fn creates_the_table_then_replaces_its_rows(kind: &'static str) {
    let db = Db::start(kind, "replaced", "", "SELECT * FROM t").await;
    let o = db.run(&[]);
    let line = format!("published 2 rows to {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind}");

    db.p.write("data/t.csv", "id,n\n3,30\n");
    db.run(&[]);
    assert_eq!(db.rows().await, ["3|30"], "{kind}");
    // Up to date: neither built nor published.
    let o = db.run(&[]);
    assert!(
        o.contains("up to date") && !o.contains(&db.table),
        "{kind}: {o}"
    );
    db.p.write("data/t.csv", "id,n\n");
    db.p.write(
        "models/m.sql",
        "SELECT CAST(id AS BIGINT) AS id, CAST(n AS BIGINT) AS n FROM t",
    );
    db.run(&[]);
    assert!(db.rows().await.is_empty(), "{kind}");
}

async fn every_type_arrives(kind: &'static str) {
    // Oracle has no type for a time of day.
    let time = match kind {
        "oracle" => "'08:30:00.500000'",
        _ => "TIME '08:30:00.5'",
    };
    let sql = format!(
        "SELECT 1 AS id, CAST('12345678901234567890.12' AS DECIMAL(38, 2)) AS amount, \
         CAST('-1234.5' AS DECIMAL(10, 2)) AS price, \
         arrow_cast('9999-12-31T23:59:59.123456', 'Timestamp(Microsecond, None)') AS ts, \
         arrow_cast('2026-01-05T10:00:00+02:00', 'Timestamp(Microsecond, Some(\"Europe/Stockholm\"))') AS tz, \
         DATE '0001-01-01' AS d, true AS b, 0.1 AS f, CAST(0.1 AS REAL) AS r, 1e300 AS far, \
         'it''s \"q\", \\N {{x}} å 資料 😀' AS s, X'00ff' AS bin, {time} AS tm, \
         arrow_cast(9223372036854775807, 'UInt64') AS big, -7 AS less, \
         CAST(3 AS SMALLINT) AS small, ' pad ' AS \"e E\" \
         UNION ALL SELECT 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL"
    );
    let db = Db::start(kind, "types", "", &sql).await;
    db.run(&[]);
    let columns = [
        "amount",
        "price",
        "ts",
        "tz",
        "d",
        "b",
        "f",
        "r",
        "far",
        "s",
        "encode(bin, 'hex')",
        "tm",
        "big",
        "less",
        "small",
        "\"e E\"",
    ];
    let texts: Vec<String> = columns
        .iter()
        .map(|c| format!("COALESCE(arrow_cast({c}, 'Utf8'), 'NULL')"))
        .collect();
    let sql = format!("SELECT {} FROM t ORDER BY id", texts.join(", "));
    let got = db.read(&sql).await;
    let (bit, zone) = match kind {
        // They have no boolean, or a number that stands for it.
        "sqlite" | "mysql" | "oracle" => ("1", if kind == "sqlite" { "Z" } else { "" }),
        "mssql" => ("true", ""),
        _ => ("true", "Z"),
    };
    let day = match kind {
        "oracle" => "0001-01-01T00:00:00",
        _ => "0001-01-01",
    };
    // SQLite's floats have 64 bits.
    let single = match kind {
        "sqlite" => "0.10000000149011612",
        _ => "0.1",
    };
    let rest = format!("2026-01-05T08:00:00{zone}|{day}|{bit}|0.1|{single}|");
    assert!(
        got[0].starts_with(&format!(
            "12345678901234567890.12|-1234.50|9999-12-31T23:59:59.123456|{rest}"
        )) || (kind == "sqlite"
            && got[0].starts_with(&format!(
                "12345678901234567890.12|-1234.5|9999-12-31T23:59:59.123456|{rest}"
            ))),
        "{kind}: {got:?}"
    );
    assert!(
        got[0].contains("|it's \"q\", \\N {x} å 資料 😀|00ff|08:30:00.5"),
        "{kind}: {got:?}"
    );
    assert!(
        got[0].ends_with("|9223372036854775807|-7|3| pad "),
        "{kind}: {got:?}"
    );
    assert_eq!(got[1], ["NULL"; 16].join("|"), "{kind}");
    // The declared types match on the second publish.
    db.run(&["--full"]);
}

async fn updates_only_the_changed_rows_by_key(kind: &'static str) {
    let db = Db::start(kind, "merged", MERGE, "SELECT * FROM t").await;
    db.run(&[]);
    // Survives only if the row is not written again.
    db.exec(&format!("UPDATE {} SET n = -1 WHERE id = 1", db.table))
        .await;
    db.p.write("data/t.csv", "id,n\n1,10\n2,25\n3,30\n");
    let o = db.run(&[]);
    let line = format!("updated 2 rows in {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    assert_eq!(db.rows().await, ["1|-1", "2|25", "3|30"], "{kind}");

    let o = db.run(&["--full-refresh"]);
    assert!(o.contains("published 3 rows"), "{kind}: {o}");
    assert_eq!(db.rows().await, ["1|10", "2|25", "3|30"], "{kind}");
}

async fn keys_differ_by_case(kind: &'static str) {
    let settings = MERGE.replace("[\"id\"]", "[\"id\", \"name\"]");
    let sql = "SELECT id, n, name FROM t";
    let db = Db::start(kind, "keyed", &settings, sql).await;
    db.p.write("data/t.csv", "id,n,name\n1,10,a\n1,10,A\n");
    db.run(&[]);
    db.p.write("data/t.csv", "id,n,name\n1,20,a\n1,20,b\n");
    db.run(&[]);
    let got = db.read("SELECT name, n FROM t ORDER BY name").await;
    assert_eq!(got, ["A|10", "a|20", "b|20"], "{kind}");
}

async fn adds_a_column_and_refuses_a_removed_or_retyped_one(kind: &'static str) {
    let db = Db::start(kind, "shaped", "", "SELECT id, n FROM t").await;
    db.run(&[]);
    db.p.write("models/m.sql", "SELECT id, 'x' AS note, n FROM t");
    db.run(&[]);
    let all = "SELECT id, n, note FROM t ORDER BY id";
    let before = ["1|10|x", "2|20|x"];
    assert_eq!(db.read(all).await, before, "{kind}");

    db.p.write("models/m.sql", "SELECT id, 'x' AS note FROM t");
    let e = db.fails();
    assert!(
        e.to_lowercase().contains("column 'n'") && e.contains("drop the table yourself"),
        "{kind}: {e}"
    );
    db.p.write(
        "models/m.sql",
        "SELECT id, 'x' AS note, CAST(n AS DATE) AS n FROM (SELECT id, DATE '2026-01-05' AS n FROM t)",
    );
    let e = db.fails();
    assert!(e.contains("in the table but"), "{kind}: {e}");
    assert_eq!(db.read(all).await, before, "{kind}");
}

async fn refuses_a_changed_key(kind: &'static str) {
    let sql = "SELECT id, n, id AS other FROM t";
    let db = Db::start(kind, "rekeyed", MERGE, sql).await;
    db.run(&[]);
    db.config(&MERGE.replace("[\"id\"]", "[\"other\"]"));
    let (ok, e) = db.try_run(&["--full-refresh"]);
    assert!(
        !ok && e.contains("is not the model's unique_key"),
        "{kind}: {e}"
    );
    assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind}");
}

async fn refuses_a_table_it_did_not_create(kind: &'static str) {
    let db = Db::start(kind, "foreign_table", "", "SELECT * FROM t").await;
    db.exec(&format!("CREATE TABLE {} (id int, n int)", db.table))
        .await;
    db.exec(&format!("INSERT INTO {} VALUES (7, 7)", db.table))
        .await;
    let e = db.fails();
    assert!(e.contains("was not created by pqflow"), "{kind}: {e}");
    assert_eq!(db.rows().await, ["7|7"], "{kind}");

    db.exec(&format!("DROP TABLE {}", db.table)).await;
    db.run(&[]);
    let config = std::fs::read_to_string(db.p.path().join("pqflow.toml")).unwrap();
    db.p.write(
        "pqflow.toml",
        &config.replace("[models.m]", "[models.other]"),
    );
    db.p.write("models/other.sql", "SELECT * FROM t");
    let e = db.fails();
    assert!(e.contains("belongs to another model"), "{kind}: {e}");
    assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind}");
}

/// The last of more rows than go in one statement is refused by an index that a user added.
async fn a_failure_part_way_keeps_the_old_rows(kind: &'static str) {
    let db = Db::start(kind, "partway", "", "SELECT * FROM t").await;
    db.run(&[]);
    db.exec(&format!(
        "CREATE UNIQUE INDEX partway_n ON {} (n)",
        db.table
    ))
    .await;
    let rows: String = (0..1500).map(|i| format!("{i},{i}\n")).collect();
    db.p.write("data/t.csv", &format!("id,n\n{rows}1500,1499\n"));
    let e = db.fails();
    let place = format!("table {}", db.table);
    assert!(e.contains(&place), "{kind}: {e}");
    assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind}");

    let drop = match kind {
        "mysql" | "mssql" => format!("DROP INDEX partway_n ON {}", db.table),
        _ => "DROP INDEX partway_n".to_string(),
    };
    db.exec(&drop).await;
    let o = db.run(&[]);
    assert!(
        o.contains("up to date") && o.contains("published 1,501 rows"),
        "{kind}: {o}"
    );
    assert_eq!(db.count().await, 1501, "{kind}");
}

async fn readers_never_see_part_of_the_rows(kind: &'static str) {
    // Another process can't open the file during a publish.
    if kind == "duckdb" {
        return;
    }
    let db = Db::start(kind, "watched", "", "SELECT * FROM t").await;
    let rows = |count: u32| -> String { (0..count).map(|i| format!("{i},{i}\n")).collect() };
    db.p.write("data/t.csv", &format!("id,n\n{}", rows(20_000)));
    db.run(&[]);
    db.p.write("data/t.csv", &format!("id,n\n{}", rows(30_000)));
    let (p, connection) = (db.p.path().to_path_buf(), db.connection.clone());
    let run = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .env("BI_DB", connection)
            .arg("-p")
            .arg(p)
            .arg("run")
            .output()
            .unwrap()
    });
    let mut seen = Vec::new();
    while !run.is_finished() {
        seen.push(db.count().await);
    }
    let o = run.await.unwrap();
    assert!(o.status.success(), "{kind}: {}", text(&o));
    assert!(seen.contains(&20_000), "{kind}: {seen:?}");
    assert!(
        seen.iter().all(|n| [20_000, 30_000].contains(n)),
        "{kind}: {seen:?}"
    );
    assert_eq!(db.count().await, 30_000, "{kind}");
}
