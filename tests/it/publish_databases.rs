//! `publish` to the databases other than Postgres, whose tests are in `publish.rs`: one set of
//! tests that each of them passes. Those that need a server are ignored by default:
//! `dev/run <server>`, such as `dev/run mysql`, starts it and runs them.
#![cfg(any(
    feature = "mysql",
    feature = "sqlite",
    feature = "duckdb",
    feature = "mssql",
    feature = "oracle",
    feature = "clickhouse",
    feature = "mongodb",
    all(feature = "adbc", feature = "postgres")
))]
// A build has some of the databases, and each runs some of the tests.
#![allow(dead_code)]

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;
use pqflow::connector::{testing, Opening, Settings};
use pqflow::internals::built_in;
use std::process::{Command, Output};

/// A distinctive directory name, so a leaked path is easy to find.
const MARK: &str = "publish-secret-dir";

/// The tests of one database, in a module of its name. `$needs` is an attribute of each.
macro_rules! database {
    ($module:ident, $name:literal, $needs:meta: $($test:ident),+ $(,)?) => {
        #[cfg(feature = $name)]
        mod $module {
            $(#[tokio::test(flavor = "multi_thread")]
            #[$needs]
            async fn $test() { super::$test($name).await })+
        }
    };
}

/// The tests that every database passes, and those of some.
macro_rules! tests {
    ($module:ident, $name:literal, $needs:meta: $($more:ident),+ $(,)?) => {
        database!($module, $name, $needs:
            creates_the_table_then_replaces_its_rows,
            every_type_arrives,
            keys_differ_by_case,
            refuses_a_table_it_did_not_create,
            a_failure_part_way_keeps_the_old_rows,
            readers_never_see_part_of_the_rows,
            passes_the_checks_for_connectors,
            a_renamed_model_keeps_its_table,
            clean_drops_only_the_table_of_a_model_that_is_gone,
            $($more),+
        );
    };
}

/// The databases that replace rows in a transaction.
macro_rules! transactions {
    ($module:ident, $name:literal, $needs:meta) => {
        tests!($module, $name, $needs:
            updates_only_the_changed_rows_by_key,
            deletes_only_the_keys_that_went_away,
            appends_only_the_new_rows_without_a_key,
            a_history_has_all_versions_in_the_table,
            adds_a_column_and_refuses_a_removed_or_retyped_one,
            refuses_a_changed_key,
            several_tables_change_together_or_not_at_all,
        );
    };
}

transactions!(sqlite, "sqlite", cfg(all()));
transactions!(duckdb, "duckdb", cfg(all()));
transactions!(mysql, "mysql", ignore = "needs MySQL: scripts/db-test.sh");
transactions!(
    mssql,
    "mssql",
    ignore = "needs SQL Server: scripts/db-test.sh"
);
transactions!(
    oracle,
    "oracle",
    ignore = "needs Oracle: scripts/db-test.sh"
);
tests!(clickhouse, "clickhouse", ignore = "needs ClickHouse: scripts/db-test.sh":
    sends_only_the_changed_rows_and_keeps_the_others,
    sends_only_the_new_rows_without_a_key,
    a_new_column_is_there_in_every_row,
    deletes_only_the_keys_that_went_away,
    a_history_has_all_versions_in_the_table,
    keeps_what_a_user_added_to_the_table,
    drops_what_a_killed_publish_left,
    a_login_that_may_not_delete_sends_all_rows,
    adds_a_column_and_refuses_a_removed_or_retyped_one,
    refuses_a_changed_key,
    refuses_a_date_it_would_change,
    refuses_a_database_that_cannot_exchange_tables,
);
tests!(mongodb, "mongodb", ignore = "needs MongoDB: scripts/db-test.sh":
    sends_only_the_changed_rows_and_keeps_the_others,
    sends_only_the_new_rows_without_a_key,
    a_new_column_is_there_in_every_row,
    deletes_only_the_keys_that_went_away,
    a_history_has_all_versions_in_the_table,
    keeps_what_a_user_added_to_the_table,
    drops_what_a_killed_publish_left,
    takes_other_columns_and_another_key,
    refuses_a_name_that_no_field_has,
);

tests!(adbc, "adbc", ignore = "needs a driver and Postgres: dev/run adbc":
    adds_a_column_and_refuses_a_removed_or_retyped_one,
    drops_what_a_killed_publish_left,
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
            "oracle" | "mongodb" => (server_url(kind), table.to_string()),
            _ => (server_url(kind), format!("bi.{table}")),
        };
        let db = Self {
            kind,
            p,
            connection,
            table,
        };
        db.config(settings);
        db.drop_if_there().await;
        db
    }

    async fn drop_if_there(&self) {
        match self.kind {
            "sqlite" | "duckdb" => {}
            "oracle" => {
                let sql = format!(
                    "BEGIN EXECUTE IMMEDIATE 'DROP TABLE {}'; EXCEPTION WHEN OTHERS THEN \
                     IF SQLCODE != -942 THEN RAISE; END IF; END;",
                    self.table
                );
                self.exec(&sql).await;
            }
            "mongodb" => self.exec(&format!(r#"{{"drop": "{}"}}"#, self.table)).await,
            _ => {
                let sql = format!("DROP TABLE IF EXISTS {}", self.table);
                self.exec(&sql).await;
            }
        }
    }

    fn config(&self, settings: &str) {
        let Self { kind, table, .. } = self;
        let driver = match *kind {
            "adbc" => ", driver = \"postgresql\"",
            _ => "",
        };
        self.p.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n[models.m]\n{settings}\
                 publish = {{ type = \"{kind}\"{driver}, connection = \"${{BI_DB}}\", table = \"{table}\" }}\n"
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

    /// Any other command, which has to succeed.
    fn pqflow(&self, args: &[&str]) -> String {
        let o = cli(&self.p, &self.connection, args);
        assert!(o.status.success(), "{}: {args:?}: {}", self.kind, text(&o));
        text(&o)
    }

    fn rename_model(&self, from: &str, to: &str) {
        let models = self.p.path().join("models");
        let file = |name: &str| models.join(format!("{name}.sql"));
        std::fs::rename(file(from), file(to)).unwrap();
        let config = std::fs::read_to_string(self.p.path().join("pqflow.toml")).unwrap();
        let config = config.replace(&format!("[models.{from}]"), &format!("[models.{to}]"));
        self.p.write("pqflow.toml", &config);
    }

    fn fails(&self) -> String {
        let (ok, text) = self.try_run(&[]);
        assert!(!ok, "{}: {text}", self.kind);
        text
    }

    /// The rows of `sql` over the table `t`, read by pqflow, as `a|b|c` with NULL as empty.
    async fn read(&self, sql: &str) -> Vec<String> {
        self.read_as("", sql).await
    }

    /// `more` is the rest of the source's settings.
    async fn read_as(&self, more: &str, sql: &str) -> Vec<String> {
        let reader = TempProject::new();
        let connection = match self.kind {
            "sqlite" | "duckdb" => {
                let path = self.p.path().join(&self.connection);
                path.display().to_string()
            }
            _ => self.connection.clone(),
        };
        let (kind, table) = (reads(self.kind), &self.table);
        reader.write(
            "pqflow.toml",
            &format!(
                "output_dir = \"out\"\n[sources]\n\
                 t = {{ type = \"{kind}\", connection = \"${{BI_DB}}\", table = \"{table}\"{more} }}\n"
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

    /// Runs one statement as the login that publishes, so it owns the tables. MongoDB's is a
    /// command in JSON.
    async fn exec(&self, sql: &str) {
        self.statement(sql, false).await;
    }

    async fn count(&self) -> u64 {
        let table = &self.table;
        let sql = match self.kind {
            "mongodb" => format!(r#"{{"count": "{table}"}}"#),
            _ => format!("SELECT count(*) AS n FROM {table}"),
        };
        self.statement(&sql, true).await
    }

    /// A table that pqflow did not create, with one row.
    async fn create_foreign(&self) {
        let table = &self.table;
        let (create, insert) = match self.kind {
            "mongodb" => (
                format!(r#"{{"create": "{table}"}}"#),
                format!(r#"{{"insert": "{table}", "documents": [{{"id": 7, "n": 7}}]}}"#),
            ),
            kind => {
                let engine = match kind {
                    "clickhouse" => " ENGINE = MergeTree ORDER BY id",
                    _ => "",
                };
                (
                    format!("CREATE TABLE {table} (id int, n int){engine}"),
                    format!("INSERT INTO {table} VALUES (7, 7)"),
                )
            }
        };
        self.exec(&create).await;
        self.exec(&insert).await;
    }

    /// A row that the model doesn't have.
    async fn add_row(&self, id: i64, n: i64) {
        let table = &self.table;
        self.exec(&match self.kind {
            "mongodb" => {
                format!(r#"{{"insert": "{table}", "documents": [{{"id": {id}, "n": {n}}}]}}"#)
            }
            _ => format!("INSERT INTO {table} (id, n) VALUES ({id}, {n})"),
        })
        .await;
    }

    async fn drop_table(&self) {
        let table = &self.table;
        self.exec(&match self.kind {
            "mongodb" => format!(r#"{{"drop": "{table}"}}"#),
            _ => format!("DROP TABLE {table}"),
        })
        .await;
    }

    /// Adds a rule to the table that 1,501 rows of which two have the `n` 1499 break.
    async fn add_rule(&self) {
        let table = &self.table;
        self.exec(&match self.kind {
            "mongodb" => format!(
                r#"{{"createIndexes": "{table}", "indexes": [{{"name": "partway_n", "key": {{"n": 1}}, "unique": true}}]}}"#
            ),
            "clickhouse" => {
                format!("ALTER TABLE {table} ADD CONSTRAINT partway_n CHECK n < 1499")
            }
            _ => format!("CREATE UNIQUE INDEX partway_n ON {table} (n)"),
        })
        .await;
    }

    async fn drop_rule(&self) {
        let table = &self.table;
        self.exec(&match self.kind {
            "mongodb" => format!(r#"{{"dropIndexes": "{table}", "index": "partway_n"}}"#),
            "clickhouse" => format!("ALTER TABLE {table} DROP CONSTRAINT partway_n"),
            "mysql" | "mssql" => format!("DROP INDEX partway_n ON {table}"),
            "adbc" => "DROP INDEX bi.partway_n".to_string(),
            _ => "DROP INDEX partway_n".to_string(),
        })
        .await;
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
            #[cfg(feature = "clickhouse")]
            "clickhouse" => servers::clickhouse(&self.connection, sql, counts).await,
            #[cfg(feature = "mongodb")]
            "mongodb" => servers::mongodb(&self.connection, sql, counts).await,
            #[cfg(all(feature = "adbc", feature = "postgres"))]
            "adbc" => {
                use crate::common::postgres::Postgres;
                let server = Postgres::connect(&self.connection).await;
                if !counts {
                    server.exec(sql).await;
                    return 0;
                }
                let counted = format!("SELECT n::text FROM ({sql}) AS counted");
                server.rows(&counted).await[0].parse().unwrap()
            }
            kind => unreachable!("{kind} is not in this build"),
        }
    }
}

/// The type of source that reads what was published: for ADBC not the same driver.
fn reads(kind: &str) -> &str {
    match kind {
        "adbc" => "postgres",
        kind => kind,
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
#[cfg(any(
    feature = "mysql",
    feature = "mssql",
    feature = "oracle",
    feature = "clickhouse",
    feature = "mongodb"
))]
mod servers {
    #[cfg(any(
        feature = "mysql",
        feature = "mssql",
        feature = "oracle",
        feature = "clickhouse"
    ))]
    use pqflow::internals::database::{self, Connection};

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
        let c = Connection::parse(&database::mysql::URL, url).unwrap();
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
        let connection = open_mssql(Connection::parse(&database::mssql::URL, url).unwrap()).await;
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
        let writer = Connection::parse(&database::mssql::URL, &url).unwrap();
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

    #[cfg(feature = "clickhouse")]
    pub async fn clickhouse(url: &str, sql: &str, counts: bool) -> u64 {
        let c = Connection::parse(&database::clickhouse::URL, url).unwrap();
        let client = clickhouse::Client::default()
            .with_url(format!("http://{}:{}", c.host, c.port))
            .with_user(c.user)
            .with_password(c.password.unwrap());
        if counts {
            return client.query(sql).fetch_one().await.unwrap();
        }
        client.query(sql).execute().await.unwrap();
        0
    }

    /// Runs a command given in JSON.
    #[cfg(feature = "mongodb")]
    pub async fn mongodb(url: &str, command: &str, counts: bool) -> u64 {
        use mongodb::bson::Document;
        let command: Document = serde_json::from_str(command).unwrap();
        let client = mongodb::Client::with_uri_str(url).await.unwrap();
        let database = client.default_database().unwrap();
        let answer = database.run_command(command).await.unwrap();
        match counts {
            true => answer.get_i32("n").unwrap() as u64,
            false => 0,
        }
    }

    /// How many collections have a name that `pattern` matches.
    #[cfg(feature = "mongodb")]
    pub async fn collections(url: &str, pattern: &str) -> u64 {
        use mongodb::bson::doc;
        let client = mongodb::Client::with_uri_str(url).await.unwrap();
        let database = client.default_database().unwrap();
        let names = database.list_collection_names();
        let names = names.filter(doc! { "name": { "$regex": pattern } });
        names.await.unwrap().len() as u64
    }

    #[cfg(feature = "oracle")]
    pub fn oracle(url: &str, sql: &str, counts: bool) -> u64 {
        let c = Connection::parse(&database::oracle::URL, url).unwrap();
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

async fn several_tables_change_together_or_not_at_all(kind: &'static str) {
    // The first only drops its table, if a server still has it.
    let first = Db::start(kind, "together_l", "", "SELECT 1 AS id")
        .await
        .table;
    let mut db = Db::start(kind, "together_m", "", "SELECT id, n FROM t").await;
    db.p.write("models/l.sql", "SELECT id, n FROM t");
    let second = db.table.clone();
    let publish = |model: &str, table: &str| {
        format!(
            "[models.{model}]\npublish = {{ type = \"{kind}\", connection = \"${{BI_DB}}\", \
             table = \"{table}\", together = \"bi\" }}\n"
        )
    };
    let (l, m) = (publish("l", &first), publish("m", &second));
    let config = format!("output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n{l}{m}");
    db.p.write("pqflow.toml", &config);
    db.run(&[]);
    db.exec(&format!("CREATE UNIQUE INDEX together_n ON {second} (n)"))
        .await;

    // The first table takes these rows, and the second doesn't.
    db.p.write("data/t.csv", "id,n\n1,11\n2,11\n");
    let error = db.fails();
    assert!(error.contains("'l', 'm' together"), "{error}");
    assert!(error.contains(&format!("table {second}")), "{error}");
    for table in [&first, &second] {
        db.table = table.clone();
        assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind} {table}");
    }

    db.p.write("data/t.csv", "id,n\n1,11\n2,21\n");
    let text = db.run(&[]);
    assert_eq!(text.matches("published").count(), 2, "{text}");
    for table in [&first, &second] {
        db.table = table.clone();
        assert_eq!(db.rows().await, ["1|11", "2|21"], "{kind} {table}");
    }
    let text = db.run(&[]);
    assert!(!text.contains("published"), "{text}");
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
    assert_eq!(db.count().await, 0, "{kind}");
}

/// Those that `connector::testing` has for a connector of anybody.
async fn passes_the_checks_for_connectors(kind: &'static str) {
    let db = Db::start(kind, "checked", "", "SELECT id, n FROM t").await;
    let connectors = built_in();
    let text = format!("connection = {:?}\ntable = {:?}", db.connection, db.table);
    let settings = Settings::from_toml("a test", &text).unwrap();
    let to = connectors.destinations().find(|to| to.name() == kind);
    let to = match kind {
        "adbc" => {
            let text = format!("driver = \"postgresql\"\n{text}");
            let settings = Settings::from_toml("a test", &text).unwrap();
            to.unwrap().parse(&settings).unwrap()
        }
        _ => to.unwrap().parse(&settings).unwrap(),
    };
    let from = connectors.sources();
    let mut from = from.filter(|from| from.name() == reads(kind));
    let from = from.next();
    let from = from.unwrap();
    // An empty collection has nothing to tell its columns from.
    let columns = match kind {
        "mongodb" => {
            "\ncolumns = { id = \"bigint\", n = \"bigint\", name = \"text\", \"Odd name\" = \"text\" }"
        }
        _ => "",
    };
    let with_columns = Settings::from_toml("a test", &format!("{text}{columns}")).unwrap();
    let written = from.parse(&with_columns).unwrap();

    let read = || async {
        let table = written.open(Opening::new("checked", db.p.path())).await?;
        let rows = SessionContext::new().read_table(table)?.collect().await?;
        Ok(rows)
    };
    testing::destination(&*to, db.p.path(), read).await.unwrap();

    let sql = "SELECT * FROM (VALUES \
        (1, 'it''s', 1.5, true, DATE '2026-01-05', TIMESTAMP '2026-01-05T10:00:00.5'), \
        (2, NULL, NULL, NULL, NULL, NULL), \
        (3, 'Å %_', -2.25, false, DATE '1999-12-31', TIMESTAMP '1999-12-31T23:59:59'), \
        (4, 'a', 0.0, true, DATE '2026-01-05', TIMESTAMP '2026-01-05T00:00:00')) \
        AS t(id, name, f, b, d, ts)";
    let db = Db::start(kind, "checked", "", sql).await;
    db.run(&[]);
    let from = from.parse(&settings).unwrap();
    let rows = testing::source(&*from, db.p.path()).await.unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
}

async fn every_type_arrives(kind: &'static str) {
    // Oracle has no type for a time of day.
    let time = match kind {
        "oracle" => "'08:30:00.500000'",
        _ => "TIME '08:30:00.5'",
    };
    // ClickHouse holds fewer years, and its text and binary are one type.
    let (last, first, bin) = match kind {
        "clickhouse" => ("2299-12-31", "1900-01-01", "0041"),
        _ => ("9999-12-31", "0001-01-01", "00ff"),
    };
    let sql = format!(
        "SELECT 1 AS id, CAST('12345678901234567890.12' AS DECIMAL(38, 2)) AS amount, \
         CAST('-1234.5' AS DECIMAL(10, 2)) AS price, \
         arrow_cast('{last}T23:59:59.123456', 'Timestamp(Microsecond, None)') AS ts, \
         arrow_cast('2026-01-05T10:00:00+02:00', 'Timestamp(Microsecond, Some(\"Europe/Stockholm\"))') AS tz, \
         DATE '{first}' AS d, true AS b, 0.1 AS f, CAST(0.1 AS REAL) AS r, 1e300 AS far, \
         'it''s \"q\", \\N {{x}} å 資料 😀' AS s, X'{bin}' AS bin, {time} AS tm, \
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
    // MongoDB's columns are declared, because a sampled decimal has 20 digits after the point.
    let types = [
        "id = 'bigint'",
        "amount = 'decimal(38, 2)'",
        "price = 'decimal(10, 2)'",
        "ts = 'timestamp'",
        "tz = 'timestamp'",
        "d = 'date'",
        "b = 'boolean'",
        "f = 'double'",
        "r = 'double'",
        "far = 'double'",
        "s = 'text'",
        "bin = 'binary'",
        "tm = 'text'",
        "big = 'bigint'",
        "less = 'bigint'",
        "small = 'bigint'",
        "'e E' = 'text'",
    ];
    let types = match kind {
        "mongodb" => format!(", columns = {{ {} }}", types.join(", ")),
        _ => String::new(),
    };
    let got = db.read_as(&types, &sql).await;
    let (bit, zone) = match kind {
        // They have no boolean, or a number that stands for it.
        "sqlite" | "oracle" => ("1", "Z"),
        "mysql" => ("1", ""),
        "mssql" | "clickhouse" => ("true", ""),
        _ => ("true", "Z"),
    };
    let day = match kind {
        "oracle" => "0001-01-01T00:00:00",
        _ => first,
    };
    // Their floats have 64 bits.
    let single = match kind {
        "sqlite" | "mongodb" => "0.10000000149011612",
        _ => "0.1",
    };
    let time = match kind {
        "mongodb" => "23:59:59.123Z",
        _ => "23:59:59.123456",
    };
    let rest = format!("{last}T{time}|2026-01-05T08:00:00{zone}|{day}|{bit}|0.1|{single}|");
    assert!(
        got[0].starts_with(&format!("12345678901234567890.12|-1234.50|{rest}"))
            || (kind == "sqlite"
                && got[0].starts_with(&format!("12345678901234567890.12|-1234.5|{rest}"))),
        "{kind}: {got:?}"
    );
    assert!(
        got[0].contains(&format!(
            "|it's \"q\", \\N {{x}} å 資料 😀|{bin}|08:30:00.5"
        )),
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

/// By a key of several types, as each has to find its row.
async fn deletes_only_the_keys_that_went_away(kind: &'static str) {
    let key = "[\"id\", \"name\", \"d\", \"at\", \"price\"]";
    let settings = MERGE.replace("[\"id\"]", key)
        + "delete_missing = true\ndelete_when = \"n BETWEEN 40 AND 49\"\n";
    let sql = "SELECT id, n, name, DATE '2026-01-05' AS d, \
               TIMESTAMP '2026-01-05T08:00:00.5' AS at, CAST(1.5 AS DECIMAL(9, 2)) AS price FROM t";
    let db = Db::start(kind, "deleted", &settings, sql).await;
    let large = i64::MAX;
    let first = format!(
        "id,n,name\n1,10,a\n1,10,A\n2,20,b\n{large},20,c\n{},20,c\n3,30,c\n",
        large - 1
    );
    db.p.write("data/t.csv", &first);
    db.run(&[]);
    // One marked, two gone, and the row at the watermark.
    let left = format!("id,n,name\n1,10,A\n2,41,b\n{},20,c\n3,30,c\n", large - 1);
    db.p.write("data/t.csv", &left);
    let o = db.run(&[]);
    let line = format!("updated 4 rows in {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    let sorted = "SELECT id, n FROM t ORDER BY id, n";
    let expected = ["1|10", "3|30", &format!("{}|20", large - 1)].map(str::to_string);
    assert_eq!(db.read(sorted).await, expected, "{kind}");
    // One gone, one that comes back.
    db.p.write(
        "data/t.csv",
        &format!("id,n,name\n1,10,A\n1,50,a\n{},20,c\n", large - 1),
    );
    let o = db.run(&[]);
    let line = format!("updated 2 rows in {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    let expected = ["1|10", "1|50", &format!("{}|20", large - 1)].map(str::to_string);
    assert_eq!(db.read(sorted).await, expected, "{kind}");
}

async fn appends_only_the_new_rows_without_a_key(kind: &'static str) {
    let settings = "materialized = \"incremental\"\nupdated_at = \"n\"\n";
    let db = Db::start(kind, "appended", settings, "SELECT * FROM t").await;
    db.run(&[]);
    // Survives only if the row is not written again.
    db.exec(&format!("UPDATE {} SET n = -1 WHERE id = 1", db.table))
        .await;
    db.p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n4,30\n");
    let o = db.run(&[]);
    let line = format!("updated 2 rows in {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    let expected = ["1|-1", "2|20", "3|30", "4|30"];
    assert_eq!(db.rows().await, expected, "{kind}");
    db.run(&[]);
    assert_eq!(db.rows().await, expected, "{kind}: a run without new rows");

    let o = db.run(&["--full-refresh"]);
    assert!(o.contains("published 4 rows"), "{kind}: {o}");
    assert_eq!(db.rows().await, ["1|10", "2|20", "3|30", "4|30"], "{kind}");
}

/// A row that is appended twice would be there twice, unlike one that is updated by its key.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_run_killed_after_it_appended_leaves_no_row_twice() {
    use pqflow::internals::remote_output::Stop;
    use pqflow::internals::runner::{self, RunOptions};
    use pqflow::internals::{load_project, Work};

    let settings = "materialized = \"incremental\"\nupdated_at = \"n\"\n";
    let db = Db::start("sqlite", "killed", settings, "SELECT * FROM t").await;
    let config = std::fs::read_to_string(db.p.path().join("pqflow.toml")).unwrap();
    db.p.write("pqflow.toml", &config.replace("${BI_DB}", &db.connection));
    db.run(&[]);
    for (stop, row) in [(Stop::AfterSave, 30), (Stop::AfterPublish, 40)] {
        let data = std::fs::read_to_string(db.p.path().join("data/t.csv")).unwrap();
        db.p.write("data/t.csv", &format!("{data}{},{row}\n", row / 10));
        let loaded = load_project(db.p.path()).unwrap();
        let options = RunOptions {
            stop: Some(stop),
            ..RunOptions::default()
        };
        let died = runner::run_with(&Work::on(&loaded), &options).await;
        assert!(died.is_err(), "{stop:?}");
    }
    db.p.write("data/t.csv", "id,n\n5,50\n");
    db.run(&[]);
    let expected = ["1|10", "2|20", "3|30", "4|40", "5|50"];
    assert_eq!(db.rows().await, expected);
}

/// `lookback` changes rows that the table has.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_model_that_rewrites_partitions_replaces_all_rows() {
    let settings = "materialized = \"incremental\"\nupdated_at = \"n\"\n\
                    partition_by = [\"day\"]\nlookback = \"3 days\"\n";
    let sql = "SELECT id, n, DATE '2026-01-01' AS day FROM t";
    let db = Db::start("sqlite", "looked_back", settings, sql).await;
    db.run(&[]);
    db.p.write("data/t.csv", "id,n\n1,5\n2,20\n3,30\n");
    db.run(&[]);
    assert_eq!(db.rows().await, ["1|5", "2|20", "3|30"]);
}

/// The key of the table has `valid_from`, or the versions of a row would replace each other.
async fn a_history_has_all_versions_in_the_table(kind: &'static str) {
    let settings = format!("{MERGE}keep_history = true\n");
    let sql = "SELECT id, n FROM t";
    let sorted = "SELECT id, n FROM t ORDER BY id, n";
    let db = Db::start(kind, "history", &settings, sql).await;
    db.run(&[]);
    db.p.write("data/t.csv", "id,n\n1,15\n2,25\n3,30\n");
    db.run(&["--full-refresh"]);
    let expected = ["1|10", "1|15", "2|20", "2|25", "3|30"];
    assert_eq!(db.read(sorted).await, expected, "{kind}");
    db.p.write("data/t.csv", "id,n\n3,40\n");
    let o = db.run(&[]);
    // The new version, and the one that it ends.
    let line = format!("updated 2 rows in {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    let sorted = "SELECT id, n, valid_to FROM t ORDER BY id, n";
    let expected = ["1|10|15", "1|15|", "2|20|25", "2|25|", "3|30|40", "3|40|"];
    assert_eq!(db.read(sorted).await, expected, "{kind}");
}

/// The run ends a version now, which is earlier than the rows of a source whose clock is ahead.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_ends_before_the_watermark_is_published() {
    let settings = format!("{MERGE}keep_history = true\ndelete_missing = true\n");
    let settings = settings.replace("\"n\"", "\"at\"");
    let sql = "SELECT id, CAST(n AS TIMESTAMP) AS at FROM t";
    let db = Db::start("sqlite", "ahead", &settings, sql).await;
    let row = |id: u32| format!("{id},2200-01-0{id}T00:00:00\n");
    db.p.write("data/t.csv", &format!("id,n\n{}{}", row(1), row(2)));
    db.run(&[]);
    db.p.write("data/t.csv", &format!("id,n\n{}", row(2)));
    let o = db.run(&[]);
    assert!(o.contains("updated 2 rows"), "{o}");
    let ended = "SELECT id, valid_to IS NULL AS now FROM t ORDER BY id";
    assert_eq!(db.read(ended).await, ["1|false", "2|true"]);
}

/// `late` changes rows from before the newest one, in the table too.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_row_reaches_the_table() {
    let sql = "SELECT id, CAST(n AS TIMESTAMP) AS at FROM t";
    let csv = |rows: &[(u32, u32)]| {
        let row = |(id, day): &(u32, u32)| format!("{id},2026-01-{day}T00:00:00\n");
        format!("id,n\n{}", rows.iter().map(row).collect::<String>())
    };
    for (name, history, updated, expected) in [
        ("late_rows", "", 1, vec!["1|10", "2|25"]),
        (
            "late_versions",
            "keep_history = true\n",
            3,
            vec!["1|10", "2|15", "2|20", "2|25"],
        ),
    ] {
        let settings = format!("{MERGE}{history}late = \"7 days\"\n").replace("\"n\"", "\"at\"");
        let db = Db::start("sqlite", name, &settings, sql).await;
        db.p.write("data/t.csv", &csv(&[(1, 10), (2, 15), (2, 25)]));
        db.run(&[]);
        db.p.write("data/t.csv", &csv(&[(2, 20)]));
        let o = db.run(&[]);
        assert!(
            o.contains(&format!("updated {updated} rows")),
            "{name}: {o}"
        );
        let days = "SELECT id, substr(at, 9, 2) AS day FROM t ORDER BY id, at";
        assert_eq!(db.read(days).await, expected, "{name}");
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_row_with_the_newest_time_reaches_the_table() {
    let settings = "materialized = \"incremental\"\nupdated_at = \"n\"\n";
    let db = Db::start("sqlite", "same_time", settings, "SELECT id, n FROM t").await;
    db.run(&[]);
    for (rows, expected) in [
        ("3,20\n", &["1|10", "2|20", "3|20"][..]),
        (
            "3,20\n4,20\n5,30\n",
            &["1|10", "2|20", "3|20", "4|20", "5|30"],
        ),
    ] {
        db.p.write("data/t.csv", &format!("id,n\n1,10\n2,20\n{rows}"));
        let o = db.run(&[]);
        assert!(!o.contains("left out"), "{o}");
        assert_eq!(db.read("SELECT id, n FROM t ORDER BY id").await, expected);
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_list_reaches_the_table_as_json() {
    let list = "SELECT 1 AS id, make_array('Ben', 'Cem, \"C\"', NULL) AS names";
    let db = Db::start("sqlite", "lists", "", list).await;
    let out = db.fails();
    assert!(
        out.contains("write to_json(names) in the model's SQL"),
        "{out}"
    );
    let json = format!("SELECT id, to_json(names) AS names FROM ({list})");
    db.p.write("models/m.sql", &json);
    db.run(&[]);
    let rows = db.read("SELECT names FROM t").await;
    assert_eq!(rows, [r#"["Ben","Cem, \"C\"",null]"#]);
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_row_of_a_counter_reaches_the_table() {
    let settings = format!("{MERGE}late = 10\n");
    let db = Db::start("sqlite", "late_numbers", &settings, "SELECT id, n FROM t").await;
    db.p.write("data/t.csv", "id,n\n1,10\n2,15\n3,25\n");
    db.run(&[]);
    db.p.write("data/t.csv", "id,n\n2,20\n3,20\n");
    let o = db.run(&[]);
    assert!(o.contains("updated 2 rows"), "{o}");
    let rows = db.read("SELECT id, n FROM t ORDER BY id").await;
    assert_eq!(rows, ["1|10", "2|20", "3|25"]);
}

/// All versions of the key go, also those that the run didn't read.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_key_leaves_the_table() {
    for (name, history) in [("erased", ""), ("erased_versions", "keep_history = true\n")] {
        let settings = format!("{MERGE}{history}erase_when = \"n > 90\"\n");
        let db = Db::start("sqlite", name, &settings, "SELECT id, n FROM t").await;
        db.run(&[]);
        db.p.write("data/t.csv", "id,n\n1,30\n2,25\n3,30\n");
        db.run(&[]);
        db.p.write("data/t.csv", "id,n\n2,99\n");
        let o = db.run(&[]);
        assert!(o.contains("erased 1 key, deleted 0 snapshots"), "{o}");
        let ids = db.read("SELECT DISTINCT id FROM t ORDER BY id").await;
        assert_eq!(ids, ["1", "3"], "{name}");
    }
}

/// Whoever gets the file can read its bytes, not only its tables. `left` is SQL of another program
/// that leaves the name in the file, in tables that are gone.
#[cfg(any(feature = "sqlite", feature = "duckdb"))]
async fn erased_name_is_in_no_byte(kind: &'static str, left: &str) -> Db {
    let settings = format!("{MERGE}erase_when = \"is_erased\"\n");
    let sql = "SELECT id, n, name, is_erased FROM t";
    let db = Db::start(kind, "forgotten", &settings, sql).await;
    let csv = |name: &str, n: u32, erased: bool| {
        let rows = (1..=300).map(|id| format!("{id},{n},{name},{erased}\n"));
        let rows = rows.collect::<String>();
        format!("id,n,name,is_erased\n0,1,Anna,false\n{rows}")
    };
    let folder = db.p.path().join(MARK);
    let files_with_name = || {
        let files = std::fs::read_dir(&folder)
            .unwrap()
            .map(|f| f.unwrap().path());
        let has_name = |file: &std::path::PathBuf| {
            let bytes = std::fs::read(file).unwrap();
            bytes
                .windows(ERASED.len())
                .any(|part| part == ERASED.as_bytes())
        };
        files.filter(has_name).collect::<Vec<_>>()
    };
    db.exec(left).await;
    assert!(!files_with_name().is_empty());
    db.p.write("data/t.csv", &csv(ERASED, 1, false));
    db.run(&[]);
    assert!(!files_with_name().is_empty());
    db.p.write("data/t.csv", &csv("", 2, true));
    db.run(&[]);
    assert_eq!(db.read("SELECT id FROM t").await, ["0"]);
    assert!(files_with_name().is_empty());
    db
}

#[cfg(any(feature = "sqlite", feature = "duckdb"))]
const ERASED: &str = "Benedikt Aigner";

/// The file is as a run of an older pqflow left it, in the mode that has a second file.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_name_is_in_no_byte_of_a_sqlite_file() {
    let left = format!(
        "PRAGMA journal_mode = WAL; PRAGMA secure_delete = OFF; CREATE TABLE old AS \
         WITH RECURSIVE r(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM r WHERE id < 999) \
         SELECT id, '{ERASED}' AS name FROM r; DROP TABLE old;"
    );
    erased_name_is_in_no_byte("sqlite", &left).await;
}

/// The file is written anew for it, so what others have in it has to come along.
#[cfg(feature = "duckdb")]
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_name_is_in_no_byte_of_a_duckdb_file() {
    let left = format!(
        "CREATE TABLE old AS SELECT range AS id, '{ERASED}' AS name FROM range(999); CHECKPOINT; \
         DROP TABLE old; CREATE SCHEMA theirs; CREATE SEQUENCE theirs.ids; \
         CREATE TYPE theirs.mood AS ENUM ('good', 'bad'); \
         CREATE TABLE theirs.a (id BIGINT PRIMARY KEY DEFAULT nextval('theirs.ids'), \
         mood theirs.mood NOT NULL, twice BIGINT GENERATED ALWAYS AS (id * 2), CHECK (id > 0)); \
         CREATE TABLE theirs.b (a BIGINT REFERENCES theirs.a (id), note VARCHAR); \
         INSERT INTO theirs.a (mood) VALUES ('good'), ('bad'); \
         INSERT INTO theirs.b VALUES (2, 'x'); CREATE INDEX notes ON theirs.b (note); \
         COMMENT ON TABLE theirs.a IS 'of others'; COMMENT ON COLUMN theirs.b.note IS 'a note'; \
         CREATE VIEW theirs.moods AS SELECT mood FROM bi.theirs.a; \
         CREATE MACRO theirs.plus(x) AS x + 1; CHECKPOINT;"
    );
    let db = erased_name_is_in_no_byte("duckdb", &left).await;
    let works = "INSERT INTO theirs.a (mood) VALUES ('good'); \
                 INSERT INTO theirs.b VALUES (3, 'y');";
    db.exec(works).await;
    for (sql, expected) in [
        ("SELECT max(twice) FROM theirs.a", 6),
        ("SELECT count(*) FROM theirs.moods", 3),
        ("SELECT theirs.plus(count(*)) FROM theirs.b", 3),
        (
            "SELECT count(*) FROM duckdb_indexes() WHERE index_name = 'notes'",
            1,
        ),
        (
            "SELECT count(*) FROM duckdb_tables() WHERE comment = 'of others'",
            1,
        ),
        (
            "SELECT count(*) FROM duckdb_columns() WHERE comment = 'a note'",
            1,
        ),
        (
            "SELECT count(*) FROM duckdb_constraints() WHERE schema_name = 'theirs'",
            5,
        ),
    ] {
        assert_eq!(db.statement(sql, true).await, expected, "{sql}");
    }
}

/// Programs that read the file with an older DuckDB, or through a link, still can.
#[cfg(all(feature = "duckdb", unix))]
#[tokio::test(flavor = "multi_thread")]
async fn a_duckdb_file_that_is_written_anew_stays_the_same_kind_of_file() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let settings = format!("{MERGE}erase_when = \"n > 90\"\n");
    let db = Db::start("duckdb", "kept", &settings, "SELECT id, n FROM t").await;
    let folder = db.p.path().join(MARK);
    let (link, file) = (folder.join("bi.db"), folder.join("real.db"));
    let create = format!(
        "ATTACH '{}' AS r (STORAGE_VERSION 'v1.2.0', BLOCK_SIZE 16384)",
        file.display()
    );
    let memory = ::duckdb::Connection::open_in_memory().unwrap();
    memory.execute_batch(&create).unwrap();
    drop(memory);
    symlink("real.db", &link).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o640)).unwrap();
    std::fs::write(folder.join("real.db.pqflow-new"), "of a stopped run").unwrap();
    let kind = || {
        let read = ::duckdb::Connection::open(&link).unwrap();
        let sql = "SELECT tags['storage_version'] || ' ' || block_size FROM duckdb_databases() \
                   JOIN pragma_database_size() USING (database_name)";
        let kind = read.query_row(sql, [], |row| row.get::<_, String>(0));
        (
            kind.unwrap(),
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        )
    };
    let before = kind();
    assert!(before.0.starts_with("v1.2.0"), "{before:?}");
    db.run(&[]);
    db.p.write("data/t.csv", "id,n\n2,99\n");
    db.run(&[]);
    assert_eq!(db.read("SELECT id FROM t").await, ["1"]);
    assert_eq!(kind(), before);
    assert!(link.is_symlink());
    let mut files: Vec<_> = std::fs::read_dir(&folder)
        .unwrap()
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, ["bi.db", "real.db"]);
}

/// Without `erase_when` a deleted row leaves no text behind either.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_row_is_overwritten_in_a_sqlite_file() {
    let db = Db::start("sqlite", "replaced", "", "SELECT id, n, name FROM t").await;
    db.p.write("data/t.csv", "id,n,name\n1,1,Benedikt Aigner\n");
    db.run(&[]);
    db.p.write("data/t.csv", "id,n,name\n1,1,Al\n");
    db.run(&[]);
    let bytes = std::fs::read(db.p.path().join(MARK).join("bi.db")).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("Aigner"));
}

async fn a_renamed_model_keeps_its_table(kind: &'static str) {
    let db = Db::start(kind, "renamed", MERGE, "SELECT * FROM t").await;
    db.run(&[]);
    db.rename_model("m", "people");
    db.pqflow(&["rename", "m", "people"]);
    // The whole table, a part of it, and the whole again with a state that `--full` has reset.
    for (n, args) in [(30, &[][..]), (40, &[]), (50, &["--full"])] {
        db.p.write("data/t.csv", &format!("id,n\n1,10\n2,{n}\n"));
        db.run(args);
        let second = format!("2|{n}");
        assert_eq!(db.rows().await, ["1|10", &second], "{kind}");
    }
}

async fn clean_drops_only_the_table_of_a_model_that_is_gone(kind: &'static str) {
    let mut db = Db::start(kind, "kept", "", "SELECT * FROM t").await;
    let kept = db.table.clone();
    let gone = kept.replace("kept", "gone");
    db.table = gone.clone();
    db.drop_if_there().await;
    db.table = kept.clone();
    let alone = std::fs::read_to_string(db.p.path().join("pqflow.toml")).unwrap();
    let of_m = alone.split_once("[models.m]").unwrap().1;
    let of_old = of_m.replace(&kept, &gone);
    let both = format!("{alone}[models.old]{of_old}");
    let build_both = |db: &Db| {
        db.p.write("pqflow.toml", &both);
        db.p.write("models/old.sql", "SELECT id, n FROM t");
        db.run(&[]);
        db.p.write("pqflow.toml", &alone);
        std::fs::remove_file(db.p.path().join("models/old.sql")).unwrap();
    };
    build_both(&db);

    let listed = db.pqflow(&["clean"]);
    assert!(
        listed.contains(&gone) && !listed.contains(&kept),
        "{listed}"
    );
    // Without `--tables` only the files go, and the table is still known, also after a run.
    let listed = db.pqflow(&["clean", "--yes"]);
    assert!(listed.contains("--tables"), "{listed}");
    db.run(&["--full"]);
    db.table = gone.clone();
    assert_eq!(db.count().await, 2, "{kind}");

    // Somebody has put a table of their own there.
    db.drop_table().await;
    db.create_foreign().await;
    let o = cli(&db.p, &db.connection, &["clean", "--yes", "--tables"]);
    let text = text(&o);
    assert!(!o.status.success(), "{text}");
    assert!(text.contains("not created by pqflow"), "{text}");
    assert!(!text.contains(MARK), "{text}");
    assert_eq!(db.count().await, 1, "{kind}");
    db.drop_table().await;

    // One that is gone already is no error, and is forgotten.
    db.pqflow(&["clean", "--yes", "--tables"]);
    assert!(db.pqflow(&["clean"]).contains("nothing"), "{kind}");
    db.table = kept.clone();
    build_both(&db);
    let text = db.pqflow(&["clean", "--yes", "--tables"]);
    assert!(text.contains(&gone) && !text.contains(&kept), "{text}");
    assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind}");
    // Fails if the table is still there.
    db.table = gone;
    db.create_foreign().await;
    db.drop_table().await;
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
    db.create_foreign().await;
    let e = db.fails();
    assert!(e.contains("was not created by pqflow"), "{kind}: {e}");
    assert_eq!(db.rows().await, ["7|7"], "{kind}");

    db.drop_table().await;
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

/// The last of more rows than go in one statement is refused by a rule that a user added.
async fn a_failure_part_way_keeps_the_old_rows(kind: &'static str) {
    let db = Db::start(kind, "partway", "", "SELECT * FROM t").await;
    db.run(&[]);
    db.add_rule().await;
    let rows: String = (0..1500).map(|i| format!("{i},{i}\n")).collect();
    db.p.write("data/t.csv", &format!("id,n\n{rows}1500,1499\n"));
    let e = db.fails();
    let place = format!("table {}", db.table);
    assert!(e.contains(&place), "{kind}: {e}");
    assert_eq!(db.rows().await, ["1|10", "2|20"], "{kind}");

    db.drop_rule().await;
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

async fn sends_only_the_changed_rows_and_keeps_the_others(kind: &'static str) {
    let settings = MERGE.replace("[\"id\"]", "[\"id\", \"name\"]");
    let sql = "SELECT id, n, name FROM t";
    let db = Db::start(kind, "swapped", &settings, sql).await;
    db.p.write("data/t.csv", "id,n,name\n1,10,a\n1,10,A\n2,20,b\n");
    db.run(&[]);
    db.add_row(9, 90).await;
    // Rows as new as the newest one of the last publish are sent again.
    for (n, name, sent) in [(30, "a", 2), (40, "a", 1), (50, "c", 2)] {
        db.p.write("data/t.csv", &format!("id,n,name\n1,{n},{name}\n"));
        let o = db.run(&[]);
        let line = format!("updated {sent} rows in {}", db.table);
        assert!(o.contains(&line), "{kind}: {o}");
    }
    // The row of the user is still there only if the others were not sent again.
    let expected = ["1|10", "1|40", "1|50", "2|20", "9|90"];
    let sorted = "SELECT id, n FROM t ORDER BY id, n";
    assert_eq!(db.read(sorted).await, expected, "{kind}");
    assert_eq!(db.count().await, 5, "{kind}");

    let o = db.run(&["--full-refresh"]);
    assert!(o.contains("published 1 rows"), "{kind}: {o}");
    assert_eq!(db.rows().await, ["1|50"], "{kind}");
}

async fn sends_only_the_new_rows_without_a_key(kind: &'static str) {
    let settings = "materialized = \"incremental\"\nupdated_at = \"n\"\n";
    let db = Db::start(kind, "grown", settings, "SELECT * FROM t").await;
    db.run(&[]);
    db.add_row(9, 90).await;
    db.p.write("data/t.csv", "id,n\n1,10\n2,20\n1,30\n");
    let o = db.run(&[]);
    let line = format!("updated 1 rows in {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    let sorted = "SELECT id, n FROM t ORDER BY id, n";
    let expected = ["1|10", "1|30", "2|20", "9|90"];
    assert_eq!(db.read(sorted).await, expected, "{kind}");
}

/// The rows that the server copies lack it, so all are sent.
async fn a_new_column_is_there_in_every_row(kind: &'static str) {
    let settings = format!("{MERGE}on_schema_change = \"append_new_columns\"\n");
    let db = Db::start(kind, "wider", &settings, "SELECT id, n FROM t").await;
    db.run(&[]);
    db.p.write("models/m.sql", "SELECT id, n, 'x' AS note FROM t");
    db.p.write("data/t.csv", "id,n\n2,25\n");
    let o = db.run(&[]);
    assert!(o.contains("published 2 rows"), "{kind}: {o}");
    let all = "SELECT id, n, note FROM t ORDER BY id";
    assert_eq!(db.read(all).await, ["1|10|", "2|25|x"], "{kind}");
    db.p.write("data/t.csv", "id,n\n2,30\n");
    let o = db.run(&[]);
    assert!(o.contains("updated 1 rows"), "{kind}: {o}");
    assert_eq!(db.read(all).await, ["1|10|", "2|30|x"], "{kind}");
}

/// As every login of a project from before only the changed rows were sent.
async fn a_login_that_may_not_delete_sends_all_rows(kind: &'static str) {
    let mut db = Db::start(kind, "former", MERGE, "SELECT * FROM t").await;
    db.connection = db
        .connection
        .replace("pqflow_writer", "pqflow_writer_former");
    db.run(&[]);
    db.p.write("data/t.csv", "id,n\n2,25\n3,30\n");
    let o = db.run(&[]);
    let line = format!("published 3 rows to {}", db.table);
    assert!(o.contains(&line), "{kind}: {o}");
    assert_eq!(db.rows().await, ["1|10", "2|25", "3|30"], "{kind}");
}

/// The rule is one of the table that is dropped, and must be one of the table in its place.
async fn keeps_what_a_user_added_to_the_table(kind: &'static str) {
    let db = Db::start(kind, "ruled", MERGE, "SELECT * FROM t").await;
    db.run(&[]);
    db.add_rule().await;
    for n in [30, 40] {
        db.p.write("data/t.csv", &format!("id,n\n3,{n}\n"));
        db.run(&[]);
    }
    db.p.write("data/t.csv", "id,n\n4,1499\n5,1499\n");
    let e = db.fails();
    assert!(e.contains("partway_n"), "{kind}: {e}");
    assert_eq!(db.rows().await, ["1|10", "2|20", "3|40"], "{kind}");
}

/// The names that a publish gives its second table, one of them on a table of a user.
async fn drops_what_a_killed_publish_left(kind: &'static str) {
    let db = Db::start(kind, "left", "", "SELECT * FROM t").await;
    db.run(&[]);
    let table = |name: &str| db.table.replace("left", name);
    let (ours, users) = (table("left__pqflow_1"), table("left__pqflow_2"));
    let mark = "Created by pqflow for model m; its rows are replaced by every publish";
    let commands = match kind {
        "mongodb" => [
            format!(r#"{{"drop": "{ours}"}}"#),
            format!(r#"{{"drop": "{users}"}}"#),
            format!(
                r#"{{"create": "{ours}", "validator": {{"$jsonSchema": {{"description": "{mark}"}}}}}}"#
            ),
            format!(r#"{{"create": "{users}"}}"#),
        ],
        "adbc" => [
            format!("DROP TABLE IF EXISTS {ours}"),
            format!("DROP TABLE IF EXISTS {users}"),
            format!("CREATE TABLE {ours} (n int); COMMENT ON TABLE {ours} IS '{mark}'"),
            format!("CREATE TABLE {users} (n int)"),
        ],
        _ => [
            format!("DROP TABLE IF EXISTS {ours}"),
            format!("DROP TABLE IF EXISTS {users}"),
            format!("CREATE TABLE {ours} (n int) ENGINE = MergeTree ORDER BY n COMMENT '{mark}'"),
            format!("CREATE TABLE {users} (n int) ENGINE = MergeTree ORDER BY n"),
        ],
    };
    for command in &commands {
        db.exec(command).await;
    }
    db.p.write("data/t.csv", "id,n\n3,30\n");
    db.run(&[]);
    assert_eq!(db.rows().await, ["3|30"], "{kind}");
    // Fails if the table is there; the publish's own second table is gone too.
    db.exec(&commands[2]).await;
    let left = match kind {
        #[cfg(feature = "mongodb")]
        "mongodb" => servers::collections(&db.connection, "^left").await,
        "adbc" => {
            let sql = "SELECT count(*) AS n FROM pg_tables \
                       WHERE schemaname = 'bi' AND starts_with(tablename, 'left')";
            db.statement(sql, true).await
        }
        _ => {
            let sql = "SELECT count(*) FROM system.tables \
                       WHERE database = 'bi' AND startsWith(name, 'left')";
            db.statement(sql, true).await
        }
    };
    assert_eq!(left, 3, "{kind}");
    for name in [ours, users] {
        db.exec(&match kind {
            "mongodb" => format!(r#"{{"drop": "{name}"}}"#),
            _ => format!("DROP TABLE {name}"),
        })
        .await;
    }
}

async fn refuses_a_date_it_would_change(kind: &'static str) {
    let db = Db::start(
        kind,
        "dated",
        "",
        "SELECT id, DATE '2299-12-31' AS n FROM t",
    )
    .await;
    db.run(&[]);
    let before = ["1|2299-12-31", "2|2299-12-31"];
    for sql in [
        "SELECT id, DATE '2300-01-01' AS n FROM t",
        "SELECT id, DATE '1899-12-31' AS n FROM t",
    ] {
        db.p.write("models/m.sql", sql);
        let e = db.fails();
        assert!(e.contains("column 'n' has a date outside"), "{e}");
        assert_eq!(db.rows().await, before);
    }
}

async fn refuses_a_database_that_cannot_exchange_tables(kind: &'static str) {
    let db = Db::start(kind, "atomic", "", "SELECT * FROM t").await;
    let config = std::fs::read_to_string(db.p.path().join("pqflow.toml")).unwrap();
    for (database, wants) in [
        ("bi_memory", "has the engine Memory"),
        ("nowhere", "there is no database 'nowhere'"),
    ] {
        db.p.write(
            "pqflow.toml",
            &config.replace("bi.atomic", &format!("{database}.atomic")),
        );
        let e = db.fails();
        assert!(e.contains(wants), "{e}");
    }
}

async fn takes_other_columns_and_another_key(kind: &'static str) {
    let db = Db::start(kind, "loose", MERGE, "SELECT * FROM t").await;
    db.run(&[]);
    db.config(&MERGE.replace("[\"id\"]", "[\"other\"]"));
    db.p.write("models/m.sql", "SELECT n, 'x' || id AS other FROM t");
    db.run(&["--full-refresh"]);
    let got = db.read("SELECT other, n FROM t ORDER BY other").await;
    assert_eq!(got, ["x1|10", "x2|20"]);
    // Two documents with one key would break the index that pqflow makes.
    let insert = r#"{"insert": "loose", "documents": [{"other": "x1"}]}"#;
    db.exec(insert).await;
    assert_eq!(db.count().await, 2);
}

async fn refuses_a_name_that_no_field_has(kind: &'static str) {
    for name in ["a.b", "$a"] {
        let sql = format!("SELECT id AS \"{name}\" FROM t");
        let db = Db::start(kind, "fields", "", &sql).await;
        let e = db.fails();
        assert!(
            e.contains(&format!("column '{name}' can't be a field")),
            "{e}"
        );
    }
}
