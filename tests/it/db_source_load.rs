use crate::common::TempProject;
use pqflow::connector::Place;
use pqflow::internals::{load_project, unit_tests, Loading};
use std::process::{Command, Output};

const SQLITE: &str = "{ type = \"sqlite\", connection = \"data/shop.db\", table = \"orders\" }";

fn project(source: &str) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nshop = {source}\n"),
    );
    project.write("models/m.sql", "SELECT id FROM shop");
    project
}

fn load_error(source: &str) -> String {
    let p = project(source);
    format!(
        "{:#}",
        Loading::of(p.path()).config().expect_err("should fail")
    )
}

fn cli(project: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(project.path())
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

#[test]
fn loads_a_sqlite_source_without_a_path() {
    let p = project(SQLITE);
    let cfg = Loading::of(p.path()).config().unwrap();
    let source = &cfg.sources["shop"];
    assert_eq!(source.path(), Some("data/shop.db"));
    let place = source.connector().unwrap().source.place();
    assert_eq!(place, Place::Table("orders".into()));
}

#[test]
fn accepts_a_schema_prefixed_table() {
    let p = project("{ type = \"sqlite\", connection = \"a.db\", table = \"main.orders\" }");
    assert!(Loading::of(p.path()).config().is_ok());
}

#[test]
fn type_with_path_or_neither_fails_naming_the_source() {
    let both =
        load_error("{ type = \"sqlite\", path = \"x\", connection = \"a.db\", table = \"t\" }");
    assert!(
        both.contains("source 'shop'") && both.contains("path"),
        "{both}"
    );
    let neither = load_error("{ freshness = \"24h\" }");
    assert!(neither.contains("source 'shop'"), "{neither}");
    let lone = load_error("{ connection = \"a.db\", table = \"t\" }");
    assert!(lone.contains("source 'shop'"), "{lone}");
}

#[test]
fn other_types_fail_naming_the_source_and_the_types() {
    let e = load_error("{ type = \"nope\", connection = \"a.db\", table = \"t\" }");
    assert!(e.contains("source 'shop'"), "{e}");
    for kind in [
        "postgres",
        "mysql",
        "sqlite",
        "duckdb",
        "clickhouse",
        "mssql",
        "oracle",
        "flight_sql",
        "odbc",
        "adbc",
        "mongodb",
        "cassandra",
    ] {
        assert!(e.contains(kind), "{e}");
    }
}

const SERVERS: [(&str, &str); 10] = [
    (
        "postgres",
        "postgres://bob:${db_load_pw:-hunter2}@db.invalid/shop",
    ),
    (
        "mysql",
        "mysql://bob:${db_load_pw:-hunter2}@db.invalid/shop",
    ),
    (
        "clickhouse",
        "clickhouse://bob:${db_load_pw:-hunter2}@db.invalid/shop",
    ),
    (
        "mssql",
        "mssql://bob:${db_load_pw:-hunter2}@db.invalid/shop",
    ),
    (
        "oracle",
        "oracle://bob:${db_load_pw:-hunter2}@db.invalid/shop",
    ),
    (
        "flight_sql",
        "https://bob:${db_load_pw:-hunter2}@db.invalid",
    ),
    (
        "odbc",
        "Driver={No Driver};Server=db.invalid;PWD=${db_load_pw:-hunter2}",
    ),
    (
        "adbc",
        "postgresql://bob:${db_load_pw:-hunter2}@db.invalid/shop",
    ),
    (
        "mongodb",
        "mongodb://bob:${db_load_pw:-hunter2}@db.invalid,db2.invalid:27018/shop?tls=false",
    ),
    (
        "cassandra",
        "cassandra://bob:${db_load_pw:-hunter2}@db.invalid,db2.invalid:9043/shop?datacenter=eu",
    ),
];

fn server(kind: &str, connection: &str) -> String {
    let driver = match kind {
        "adbc" => "driver = \"none\", ",
        _ => "",
    };
    format!(
        "{{ type = \"{kind}\", {driver}connection = \"{connection}\", table = \"public.orders\" }}"
    )
}

#[test]
fn loads_server_sources_without_showing_the_connection() {
    for (kind, connection) in SERVERS {
        let p = project(&server(kind, connection));
        let cfg = Loading::of(p.path()).config().unwrap();
        let source = &cfg.sources["shop"];
        assert!(source.connector().is_some() && source.path().is_none());
        assert!(!format!("{source:?}").contains("hunter2"));
        let o = cli(&p, &["dag"]);
        assert!(o.status.success(), "{}", text(&o));
        assert!(!text(&o).contains("hunter2"), "{}", text(&o));
    }
}

#[test]
fn a_bad_server_connection_fails_without_showing_it() {
    for (kind, connection) in [
        ("postgres", "mysql://bob:hunter2@h/d"),
        ("postgres", "hunter2"),
        ("mysql", "mysql://bob:hunter2@h"),
        ("mysql", "mysql://bob:hunter2${oops@h/d"),
        ("mysql", "mysql://bob:hunter2${o-o}@h/d"),
        ("clickhouse", "https://bob:hunter2@h/d"),
        ("clickhouse", "clickhouse://bob:hunter2@h/d?sslmode=require"),
        (
            "clickhouse",
            "clickhouse://bob:hunter2@h/d?sslrootcert=ca.pem",
        ),
        ("clickhouse", "clickhouse://bob:hunter2@h/d?compression=lz4"),
        ("mssql", "Server=h;User Id=bob;Password=hunter2"),
        ("mssql", "mssql://bob:hunter2@h/d?sslmode=true"),
        ("mssql", "mssql://bob:hunter2@h/d?encrypt=false"),
        ("oracle", "bob/hunter2@//h:1521/shop"),
        ("oracle", "oracle://bob:hunter2@h"),
        ("oracle", "oracle://bob:hunter2@h/shop?sslmode=require"),
        ("oracle", "oracle://bob:hunter2@h/shop?sslrootcert=ca.pem"),
        ("flight_sql", "http://bob:hunter2@db.example:32010"),
        ("flight_sql", "https://bob:hunter2@h/d"),
        ("flight_sql", "https://bob:hunter2@h?token=x"),
        ("flight_sql", "grpc://bob:hunter2@h"),
        ("odbc", "postgres://bob:hunter2@h/d"),
        ("odbc", "Server=h;PWD=hunter2"),
        ("odbc", "Driver={X;PWD=hunter2"),
        ("adbc", "profile://hunter2"),
        ("mongodb", "postgres://bob:hunter2@h/d"),
        ("mongodb", "mongodb://bob:hunter2@h"),
        ("mongodb", "mongodb://bob:hunter2/x@h/d"),
        ("mongodb", "mongodb+srv://bob:hunter2@h?tls=true"),
        ("cassandra", "cassandra://bob:hunter2@a,b"),
        ("cassandra", "cassandra://bob:hunter2@a,,b/shop"),
        (
            "cassandra",
            "cassandra://bob:hunter2@h/shop?sslmode=require",
        ),
        ("cassandra", "cassandra://bob:hunter2@h/shop?tls=false"),
    ] {
        let e = load_error(&server(kind, connection));
        assert!(e.contains("source 'shop'"), "{connection}: {e}");
        assert!(!e.contains("hunter2"), "{connection}: {e}");
    }
    let e = load_error("\"postgres://bob:hunter2@h/d\"");
    assert!(e.contains("source 'shop'") && e.contains("type ="), "{e}");
    assert!(!e.contains("hunter2"), "{e}");
}

#[test]
fn a_toml_error_on_a_connection_line_does_not_quote_it() {
    let e = load_error("{ type = \"mysql\", connection = \"mysql://bob:hunter2@h/d\" table }");
    assert!(e.contains("line 3") && !e.contains("hunter2"), "{e}");
}

#[test]
fn a_password_in_the_file_gives_a_warning() {
    let p = project(&server("mysql", "mysql://bob:hunter2@h/d"));
    let out = text(&cli(&p, &["dag"]));
    assert!(
        out.contains("warning: source 'shop'") && !out.contains("hunter2"),
        "{out}"
    );
    let options = |password: &str| {
        let options = format!("{{ host = \"h\", \"adbc.x.password\" = \"{password}\" }}");
        project(&format!(
            "{{ type = \"adbc\", driver = \"none\", options = {options}, table = \"t\" }}"
        ))
    };
    let out = text(&cli(&options("hunter2"), &["dag"]));
    assert!(
        out.contains("warning: source 'shop': the option \"adbc.x.password\"")
            && !out.contains("hunter2"),
        "{out}"
    );
    let out = text(&cli(&options("${db_load_pw:-hunter2}"), &["dag"]));
    assert!(!out.contains("warning"), "{out}");
    let p = project(&server("mysql", "mysql://bob:${db_load_pw:-}@h/d"));
    let out = text(&cli(&p, &["dag"]));
    assert!(!out.contains("warning"), "{out}");
}

#[test]
fn a_server_source_without_the_feature_names_it() {
    let built = [
        #[cfg(feature = "postgres")]
        "postgres",
        #[cfg(feature = "mysql")]
        "mysql",
        #[cfg(feature = "clickhouse")]
        "clickhouse",
        #[cfg(feature = "mssql")]
        "mssql",
        #[cfg(feature = "oracle")]
        "oracle",
        #[cfg(feature = "flight_sql")]
        "flight_sql",
        #[cfg(feature = "odbc")]
        "odbc",
        #[cfg(feature = "adbc")]
        "adbc",
        #[cfg(feature = "mongodb")]
        "mongodb",
        #[cfg(feature = "cassandra")]
        "cassandra",
        "",
    ];
    for (kind, connection) in SERVERS {
        if built.contains(&kind) {
            continue;
        }
        let p = project(&server(kind, connection));
        for (command, succeeds) in [("run", false), ("catalog", true)] {
            let o = cli(&p, &[command]);
            assert_eq!(o.status.success(), succeeds, "{}", text(&o));
            let out = text(&o);
            assert!(out.contains("source 'shop'"), "{out}");
            assert!(
                out.contains(&format!("cargo build --features {kind}")),
                "{out}"
            );
            assert!(!out.contains("hunter2"), "{out}");
        }
    }
}

#[test]
fn file_keys_on_a_sqlite_source_fail_naming_the_source() {
    for extra in [
        "freshness = \"24h\"",
        "format = \"csv\"",
        "compression = \"gzip\"",
        "has_header = false",
        "delimiter = \";\"",
    ] {
        let e = load_error(&format!(
            "{{ type = \"sqlite\", connection = \"a.db\", table = \"t\", {extra} }}"
        ));
        assert!(e.contains("source 'shop'"), "{extra}: {e}");
    }
}

#[test]
fn missing_or_bad_connection_and_table_fail_naming_the_source() {
    for source in [
        "{ type = \"sqlite\", table = \"t\" }",
        "{ type = \"sqlite\", connection = \"a.db\" }",
        "{ type = \"sqlite\", connection = 3, table = \"t\" }",
        "{ type = \"sqlite\", connection = \"a.db\", table = 3 }",
        "{ type = \"sqlite\", connection = \"s3://b/a.db\", table = \"t\" }",
        "{ type = \"duckdb\", connection = \"md:shop://x\", table = \"t\" }",
        "{ type = \"duckdb\", connection = \"a.duckdb\", table = \"t\", freshness = \"1h\" }",
        "{ type = \"sqlite\", connection = \"a.db\", table = \"t; DROP TABLE x\" }",
        "{ type = \"sqlite\", connection = \"a.db\", table = \"1t\" }",
        "{ type = \"sqlite\", connection = \"a.db\", table = \"a.b.c\" }",
        "{ type = \"sqlite\", connection = \"a.db\", table = \"\" }",
    ] {
        let e = load_error(source);
        assert!(e.contains("source 'shop'"), "{source}: {e}");
    }
}

#[test]
fn only_a_mongodb_source_takes_declared_columns_and_any_table_name() {
    let mongodb =
        |more: &str| format!("{{ type = \"mongodb\", connection = \"mongodb://h/shop\", {more} }}");
    let p = project(&mongodb(
        "table = \"order-items.2026\", columns = { \"Odd name\" = \"Decimal(10, 2)\", id = \"bigint\" }",
    ));
    let cfg = Loading::of(p.path()).config().unwrap();
    let place = cfg.sources["shop"].connector().unwrap().source.place();
    assert_eq!(place, Place::Table("order-items.2026".into()));

    for (source, wants) in [
        (mongodb("table = \"\""), "collection"),
        (mongodb("table = \"t\", columns = {}"), "columns is empty"),
        (mongodb("table = \"t\", columns = \"id\""), "must be a table"),
        (
            mongodb("table = \"t\", columns = { id = 3 }"),
            "column \"id\" must have a type",
        ),
        (
            mongodb("table = \"t\", columns = { id = \"varchar\" }"),
            "column \"id\": \"varchar\" is not a type",
        ),
        (
            mongodb("table = \"t\", freshness = \"1h\""),
            "type, connection, table and columns",
        ),
        (
            "{ type = \"sqlite\", connection = \"a.db\", table = \"t\", columns = { id = \"text\" } }"
                .to_string(),
            "columns does not apply to a sqlite source",
        ),
    ] {
        let e = load_error(&source);
        assert!(e.contains("source 'shop'") && e.contains(wants), "{e}");
    }
}

#[test]
fn unset_variable_in_connection_fails_naming_the_source() {
    let p = project("{ type = \"sqlite\", connection = \"${db_load_unset_var}\", table = \"t\" }");
    let e = format!("{:#}", Loading::of(p.path()).config().unwrap_err());
    assert!(
        e.contains("source 'shop'") && e.contains("db_load_unset_var"),
        "{e}"
    );
}

#[test]
fn connection_expands_variables_with_defaults() {
    let p = project(
        "{ type = \"sqlite\", connection = \"${db_load_unset_var:-fallback.db}\", table = \"t\" }",
    );
    assert_eq!(
        Loading::of(p.path()).config().unwrap().sources["shop"].path(),
        Some("fallback.db")
    );
}

#[test]
fn dag_works_with_a_sqlite_source() {
    let p = project(SQLITE);
    let o = cli(&p, &["dag"]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("shop (source)"), "{}", text(&o));
}

#[tokio::test]
async fn unit_test_with_given_rows_never_opens_the_database() {
    let p = project(SQLITE);
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\nshop = {SQLITE}\n\
             [unit_tests.t]\nmodel = \"m\"\ngiven.shop = [{{ id = 1 }}, {{ id = 2 }}]\n\
             expect = [{{ id = 1 }}, {{ id = 2 }}]\n"
        ),
    );
    let loaded = load_project(p.path()).unwrap();
    let outcomes = unit_tests::run(&loaded).await.unwrap();
    assert!(outcomes.iter().all(|o| o.passed()), "{outcomes:?}");
    let o = cli(&p, &["test", "--unit"]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(!p.path().join("data").exists());
}

#[cfg(not(feature = "sqlite"))]
#[test]
fn run_without_the_feature_names_the_source_and_how_to_enable_it() {
    let p = project(SQLITE);
    let o = cli(&p, &["run"]);
    assert!(!o.status.success());
    let out = text(&o);
    assert!(
        out.contains("source 'shop'") && out.contains("sqlite"),
        "{out}"
    );
    assert!(out.contains("cargo build --features sqlite"), "{out}");
}

#[cfg(not(feature = "duckdb"))]
#[test]
fn a_duckdb_source_without_the_feature_names_it() {
    let p = project("{ type = \"duckdb\", connection = \"a.duckdb\", table = \"orders\" }");
    for (command, succeeds) in [("dag", true), ("run", false), ("catalog", true)] {
        let o = cli(&p, &[command]);
        assert_eq!(o.status.success(), succeeds, "{}", text(&o));
        let named = text(&o).contains("cargo build --features duckdb");
        assert_eq!(named, command != "dag", "{}", text(&o));
    }
}

#[cfg(not(feature = "sqlite"))]
#[test]
fn catalog_without_the_feature_gives_a_reason() {
    let p = project(SQLITE);
    let o = cli(&p, &["catalog"]);
    assert!(o.status.success(), "{}", text(&o));
    let out = text(&o);
    assert!(out.contains("\"type\": \"sqlite\""), "{out}");
    assert!(out.contains("cargo build --features sqlite"), "{out}");
}

#[test]
fn watch_does_not_watch_a_database_source() {
    use pqflow::internals::watch::{changes, snapshot, Changes};
    let p = project(SQLITE);
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    std::fs::write(p.path().join("data/shop.db"), "one").unwrap();
    let loaded = load_project(p.path()).unwrap();
    let before = snapshot(p.path(), Some(&loaded));
    assert!(
        before.keys().all(|path| !path.ends_with("shop.db")),
        "{before:?}"
    );
    std::fs::write(p.path().join("data/shop.db"), "changed, and longer").unwrap();
    let after = snapshot(p.path(), Some(&loaded));
    assert_eq!(changes(&loaded, &before, &after), Changes::Nothing);
}
