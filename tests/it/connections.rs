//! `[connections]`: a database that sources and `publish` use by its name.

use crate::common::TempProject;
use anyhow::{bail, Result};
use pqflow::connector::{Settings, Source, SourceType};
use pqflow::internals::built_in;
use pqflow::internals::config::Config;
use pqflow::internals::event::Events;
use pqflow::internals::ProjectFiles;
use std::sync::{Arc, Mutex};

const PASSWORD: &str = "hunter2";
const ADDRESS: &str = "postgres://bob:hunter2@db.example/shop";

/// Loads a project whose only set variable is `DB`.
fn load(toml: &str) -> Result<Config> {
    let p = TempProject::new();
    p.write("pqflow.toml", toml);
    Config::load_with(
        &ProjectFiles::of(p.path()),
        &built_in(),
        |name| Ok((name == "DB").then(|| ADDRESS.to_string())),
        &Events::default(),
    )
}

#[track_caller]
fn refused(toml: &str, expected: &str) {
    let error = format!("{:#}", load(toml).expect_err(expected));
    assert!(error.ends_with(expected), "{error}");
    for secret in [PASSWORD, "db.example"] {
        assert!(!error.contains(secret), "{error}");
    }
}

#[test]
fn a_name_that_is_not_known_is_not_quoted() {
    let connections = "[connections]\n\
                       shop = { type = \"postgres\", connection = \"${DB}\" }\n\
                       billing = { type = \"mysql\", connection = \"${DB}\" }\n";
    let text = "its connection isn't one of [connections], which has \"billing\" and \"shop\"; \
                an address needs a type next to it";
    for written in ["shpo", ADDRESS] {
        refused(
            &format!("{connections}[sources]\ns = {{ connection = \"{written}\", table = \"t\" }}"),
            &format!("source 's': {text}"),
        );
        refused(
            &format!(
                "{connections}[sources]\n[models.m]\n\
                 publish = {{ connection = \"{written}\", table = \"t\" }}"
            ),
            &format!("model 'm': publish: {text}"),
        );
    }
    refused(
        "[connections]\n[sources]\ns = { connection = \"shop\", table = \"t\" }",
        "source 's': its connection isn't one of [connections], which has none; an address needs \
         a type next to it",
    );
}

#[test]
fn a_connection_is_checked_also_when_nothing_uses_it() {
    let types = "\"postgres\", \"mysql\", \"sqlite\", \"duckdb\", \"clickhouse\", \"mssql\", \
                 \"oracle\", \"flight_sql\", \"odbc\", \"adbc\", \"mongodb\" or \"cassandra\"";
    let shape = "{ type = \"postgres\", connection = \"${NAME}\" }";
    for (written, expected) in [
        (
            format!("{{ connection = \"{ADDRESS}\" }}"),
            format!("needs a type ({types})"),
        ),
        (
            format!("{{ type = \"{ADDRESS}\", connection = \"x\" }}"),
            format!("type must be {types}"),
        ),
        (
            format!("{{ type = 5, connection = \"{ADDRESS}\" }}"),
            format!("type must be a string ({types})"),
        ),
        (
            "{ type = \"http_api\", url = \"https://x\" }".to_string(),
            format!("\"http_api\" has no connection to name; type must be {types}"),
        ),
        (
            "{ type = \"file\", path = \"x.csv\" }".to_string(),
            format!("\"file\" has no connection to name; type must be {types}"),
        ),
        (
            format!("{{ type = \"postgres\", connection = \"{ADDRESS}\", table = \"t\" }}"),
            "\"table\" does not apply to a postgres connection; it takes only type, \
             connection and timeout"
                .to_string(),
        ),
        (
            "{ type = \"adbc\", driver = \"d\", table = \"t\" }".to_string(),
            "\"table\" does not apply to a adbc connection; it takes only type, driver, \
             connection and options"
                .to_string(),
        ),
        (
            "{ type = \"postgres\" }".to_string(),
            format!("has only a type; it must look like {shape}"),
        ),
        (format!("\"{ADDRESS}\""), format!("must look like {shape}")),
    ] {
        refused(
            &format!("[sources]\n[connections]\nshop = {written}"),
            &format!("connection 'shop': {expected}"),
        );
    }
    refused(
        "connections = 5\n[sources]",
        &format!("connections must be a table, with a line such as shop = {shape}"),
    );
}

#[test]
fn a_key_of_the_connection_cannot_be_set_again() {
    refused(
        "[connections]\nlake = { type = \"adbc\", driver = \"d\", connection = \"${DB}\" }\n\
         [sources]\ns = { connection = \"lake\", driver = \"e\", table = \"t\" }",
        "source 's': \"driver\" is set by the connection 'lake' already",
    );
}

#[test]
fn a_model_cannot_be_published_to_what_is_only_a_source() {
    refused(
        "[connections]\nring = { type = \"cassandra\", connection = \"${DB}\" }\n[sources]\n\
         [models.m]\npublish = { connection = \"ring\", table = \"t\" }",
        "model 'm': publish: the connection 'ring' has the type \"cassandra\", which can only be a \
         source; a model can be published to \"postgres\", \"mysql\", \"sqlite\", \"duckdb\", \
         \"clickhouse\", \"mssql\", \"oracle\", \"adbc\" or \"mongodb\"",
    );
}

#[test]
fn an_unset_variable_matters_only_when_the_connection_is_used() {
    let connections = "[connections]\nshop = { type = \"postgres\", connection = \"${UNSET}\" }\n";
    load(&format!("{connections}[sources]\n")).unwrap();
    refused(
        &format!("{connections}[sources]\ns = {{ connection = \"shop\", table = \"t\" }}"),
        "source 's' (connection 'shop') connection uses ${UNSET}, which is not set",
    );
    refused(
        &format!(
            "{connections}[sources]\n[models.m]\n\
             publish = {{ connection = \"shop\", table = \"t\" }}"
        ),
        "model 'm' publish (connection 'shop') connection uses ${UNSET}, which is not set",
    );
}

/// A type of another program, which keeps the settings it is given.
#[derive(Clone, Default)]
struct Feed(Arc<Mutex<Vec<String>>>);

impl SourceType for Feed {
    fn name(&self) -> &str {
        "feed"
    }

    fn variables(&self) -> &[&str] {
        &["connection", "token"]
    }

    fn parse(&self, settings: &Settings) -> Result<Arc<dyn Source>> {
        let text = ["connection", "token", "topic"].map(|key| settings.text(key).unwrap());
        self.0.lock().unwrap().push(text.join(" "));
        bail!("read")
    }
}

#[test]
fn a_type_of_another_program_gets_the_keys_of_the_connection() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "[connections]\nnews = { type = \"feed\", connection = \"${DB}\", token = \"t$$\" }\n\
         [sources]\ns = { connection = \"news\", topic = \"${DB}\" }",
    );
    let feed = Feed::default();
    let error = Config::load_with(
        &ProjectFiles::of(p.path()),
        &built_in().with_source(feed.clone()),
        |_| Ok(Some("${DB}".to_string())),
        &Events::default(),
    )
    .unwrap_err();
    assert!(format!("{error:#}").ends_with("source 's': read"));
    // Each text is expanded once, and `topic` isn't one that the type expands.
    assert_eq!(*feed.0.lock().unwrap(), ["${DB} t$ ${DB}"]);
}

#[cfg(feature = "sqlite")]
mod runs {
    use super::*;
    use std::process::{Command, Output};

    fn pqflow(p: &TempProject, args: &[&str]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
        command.arg("-p").arg(p.path()).args(args).output().unwrap()
    }

    #[track_caller]
    fn run(p: &TempProject) -> String {
        let o = pqflow(p, &["run"]);
        let text = String::from_utf8_lossy(&o.stdout).into_owned();
        let errors = String::from_utf8_lossy(&o.stderr);
        assert!(o.status.success(), "{text}{errors}");
        text + &errors
    }

    fn sqlite(p: &TempProject, file: &str, sql: &str) -> String {
        let mut command = Command::new("sqlite3");
        let o = command.arg(p.path().join(file)).arg(sql).output().unwrap();
        assert!(o.status.success(), "{o:?}");
        String::from_utf8(o.stdout).unwrap()
    }

    /// `shop.db` and `billing.db` with a table `orders` each.
    fn databases() -> TempProject {
        let p = TempProject::new();
        sqlite(
            &p,
            "shop.db",
            "CREATE TABLE orders (id INTEGER, amount REAL); INSERT INTO orders VALUES (1, 5), (2, 7);
             CREATE TABLE names (id INTEGER, name TEXT); INSERT INTO names VALUES (1, 'a'), (2, 'b');",
        );
        sqlite(
            &p,
            "billing.db",
            "CREATE TABLE orders (id INTEGER, paid REAL); INSERT INTO orders VALUES (1, 5), (2, 3);",
        );
        p
    }

    const CONNECTIONS: &str = "output_dir = \"out\"\n[connections]\n\
                               shop = { type = \"sqlite\", connection = \"shop.db\" }\n\
                               billing = { type = \"sqlite\", connection = \"billing.db\" }\n\
                               bi = { type = \"sqlite\", connection = \"bi.db\" }\n";

    #[test]
    fn two_databases_of_one_type_are_joined_and_published_to_a_third() {
        let p = databases();
        p.write(
            "pqflow.toml",
            &format!(
                "{CONNECTIONS}[sources]\n\
                 orders = {{ connection = \"shop\", table = \"orders\" }}\n\
                 names = {{ connection = \"shop\", table = \"names\" }}\n\
                 bills = {{ connection = \"billing\", table = \"orders\" }}\n\
                 [models.m]\npublish = {{ connection = \"bi\", table = \"open\" }}\n"
            ),
        );
        p.write(
            "models/m.sql",
            "SELECT n.name, o.amount - b.paid AS open FROM orders o
             JOIN bills b ON b.id = o.id JOIN names n ON n.id = o.id",
        );
        run(&p);
        let published = sqlite(&p, "bi.db", "SELECT name, open FROM open ORDER BY name");
        assert_eq!(published, "a|0.0\nb|4.0\n");
    }

    #[test]
    fn a_connection_serves_a_source_and_publish_but_not_for_the_same_table() {
        let p = databases();
        p.write(
            "models/m.sql",
            "SELECT id, amount * 2 AS amount FROM orders",
        );
        let publish_to = |table: &str| {
            p.write(
                "pqflow.toml",
                &format!(
                    "{CONNECTIONS}[sources]\n\
                     orders = {{ connection = \"shop\", table = \"orders\" }}\n\
                     [models.m]\npublish = {{ connection = \"shop\", table = \"{table}\" }}\n"
                ),
            );
        };
        publish_to("orders");
        let refused = pqflow(&p, &["run"]);
        let error = String::from_utf8_lossy(&refused.stderr).into_owned();
        assert!(!refused.status.success());
        assert!(error.contains("source 'orders'"), "{error}");
        assert_eq!(
            sqlite(&p, "shop.db", "SELECT SUM(amount) FROM orders"),
            "12.0\n"
        );

        publish_to("doubled");
        run(&p);
        assert_eq!(
            sqlite(&p, "shop.db", "SELECT SUM(amount) FROM doubled"),
            "24.0\n"
        );
    }

    #[test]
    fn moving_an_address_into_a_connection_builds_and_publishes_nothing_again() {
        let p = TempProject::new();
        p.write("events.csv", "id\n1\n2\n");
        p.write("models/m.sql", "SELECT id FROM events");
        let config = |connections: &str, publish: &str| {
            p.write(
                "pqflow.toml",
                &format!(
                    "output_dir = \"out\"\n{connections}[sources]\nevents = \"events.csv\"\n\
                     [models.m]\npublish = {{ {publish}, table = \"m\" }}\n"
                ),
            );
        };
        config("", "type = \"sqlite\", connection = \"bi.db\"");
        run(&p);
        assert_eq!(sqlite(&p, "bi.db", "SELECT COUNT(*) FROM m"), "2\n");
        let before = std::fs::read(p.path().join("bi.db")).unwrap();

        config(
            "[connections]\nbi = { type = \"sqlite\", connection = \"bi.db\" }\n",
            "connection = \"bi\"",
        );
        let second = run(&p);
        assert!(second.contains("up to date"), "{second}");
        assert_eq!(std::fs::read(p.path().join("bi.db")).unwrap(), before);

        p.write("events.csv", "id\n1\n2\n3\n");
        run(&p);
        assert_eq!(sqlite(&p, "bi.db", "SELECT COUNT(*) FROM m"), "3\n");
    }

    #[test]
    fn a_written_password_is_warned_about_once() {
        let p = TempProject::new();
        p.write(
            "pqflow.toml",
            &format!(
                "[connections]\nshop = {{ type = \"postgres\", connection = \"{ADDRESS}\" }}\n\
                 [sources]\n\
                 a = {{ connection = \"shop\", table = \"a\" }}\n\
                 b = {{ connection = \"shop\", table = \"b\" }}\n"
            ),
        );
        p.write("models/m.sql", "SELECT 1 AS one");
        let o = pqflow(&p, &["dag"]);
        assert!(o.status.success(), "{o:?}");
        let text = String::from_utf8_lossy(&o.stdout) + String::from_utf8_lossy(&o.stderr);
        assert_eq!(text.matches("has a password written").count(), 1, "{text}");
        assert!(
            text.contains("connection 'shop': the connection has a password"),
            "{text}"
        );
        assert!(!text.contains(PASSWORD), "{text}");
    }
}
