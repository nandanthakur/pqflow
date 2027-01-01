//! How long a run waits for a database that takes the connection and then says nothing. A test of
//! one that stops in the middle of its rows is in `server_sources.rs`, as it needs the servers.

use crate::common::TempProject;
use std::process::{Command, Output};

fn pqflow(p: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap()
}

fn text(o: &Output) -> String {
    let printed = [o.stdout.as_slice(), o.stderr.as_slice()].concat();
    String::from_utf8(printed).unwrap()
}

/// What loading a project with these lines in `pqflow.toml` says.
fn load(config: &str) -> Output {
    let p = TempProject::new();
    p.write("pqflow.toml", config);
    p.write("models/m.sql", "SELECT 1 AS n");
    pqflow(&p, &["dag"])
}

#[test]
fn a_timeout_is_a_number_of_seconds_minutes_or_hours() {
    let places = |kind: &str, timeout: &str| {
        let at = format!("type = \"{kind}\", connection = \"{kind}://u@h/d\", timeout = {timeout}");
        [
            format!("[sources]\ns = {{ {at}, table = \"t\" }}"),
            format!("[sources]\n[models.m]\npublish = {{ {at}, table = \"t\" }}"),
            format!(
                "[connections]\nc = {{ {at} }}\n[sources]\ns = {{ connection = \"c\", table = \"t\" }}"
            ),
        ]
    };
    for kind in ["postgres", "mysql", "clickhouse", "mssql", "oracle"] {
        for timeout in ["\"10s\"", "\"5m\"", "\"1h\""] {
            for config in places(kind, timeout) {
                let o = load(&config);
                assert!(o.status.success(), "{config}: {}", text(&o));
            }
        }
    }
    for timeout in [
        "\"0s\"",
        "\"10\"",
        "\"soon\"",
        "\"-1s\"",
        "\"1.5s\"",
        "\"99999h\"",
        "10",
    ] {
        for config in places("postgres", timeout) {
            let o = load(&config);
            assert!(!o.status.success(), "{config}");
            assert!(
                text(&o).contains("timeout must be"),
                "{config}: {}",
                text(&o)
            );
        }
    }
}

/// Nothing may be set that does nothing.
#[test]
fn a_database_that_pqflow_cannot_stop_waiting_for_takes_no_timeout() {
    for (kind, connection) in [
        ("sqlite", "a.db"),
        ("duckdb", "a.duckdb"),
        ("mongodb", "mongodb://h/d"),
        ("cassandra", "cassandra://h/d"),
        ("odbc", "Driver=x"),
    ] {
        let at = format!("type = \"{kind}\", connection = \"{connection}\", timeout = \"10s\"");
        for config in [
            format!("[sources]\ns = {{ {at}, table = \"t\" }}"),
            format!("[sources]\n[connections]\nc = {{ {at} }}"),
        ] {
            let o = load(&config);
            assert!(!o.status.success(), "{config}");
            assert!(text(&o).contains("timeout"), "{config}: {}", text(&o));
        }
    }
}

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "clickhouse",
    feature = "mssql"
))]
mod silent {
    use super::*;
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    const PASSWORD: &str = "hunter2";
    const KINDS: &[&str] = &[
        #[cfg(feature = "postgres")]
        "postgres",
        #[cfg(feature = "mysql")]
        "mysql",
        #[cfg(feature = "clickhouse")]
        "clickhouse",
        #[cfg(feature = "mssql")]
        "mssql",
    ];

    /// The URL of a server that takes every connection and never answers. It ends with the process.
    fn server(kind: &str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || listener.incoming().collect::<Vec<_>>());
        let tls = match kind {
            "mysql" => "disabled",
            _ => "disable",
        };
        format!("{kind}://etl:{PASSWORD}@{address}/shop?sslmode={tls}")
    }

    #[track_caller]
    fn times_out(p: &TempProject, kind: &str, owner: &str) {
        let started = Instant::now();
        let o = pqflow(p, &["run"]);
        let (printed, took) = (text(&o), started.elapsed());
        assert!(!o.status.success(), "{kind}: {printed}");
        for part in ["timed out", "within 2s", owner] {
            assert!(printed.contains(part), "{kind}: {part}: {printed}");
        }
        assert!(!printed.contains(PASSWORD), "{kind}: {printed}");
        assert!(took >= Duration::from_secs(2), "{kind}: {took:?}");
        assert!(took < Duration::from_secs(20), "{kind}: {took:?}");
    }

    #[test]
    fn a_source_that_never_answers_ends_the_run() {
        for kind in KINDS {
            let p = TempProject::new();
            p.write(
                "pqflow.toml",
                &format!(
                    "[connections]\nc = {{ type = \"{kind}\", connection = \"{}\", \
                     timeout = \"2s\" }}\n[sources]\ns = {{ connection = \"c\", table = \"t\" }}",
                    server(kind)
                ),
            );
            p.write("models/m.sql", "SELECT * FROM s");
            times_out(&p, kind, "source 's'");
        }
    }

    #[test]
    fn a_destination_that_never_answers_ends_the_run() {
        for kind in KINDS {
            let p = TempProject::new();
            p.write(
                "pqflow.toml",
                &format!(
                    "[sources]\n[models.m]\npublish = {{ type = \"{kind}\", \
                     connection = \"{}\", table = \"t\", timeout = \"2s\" }}",
                    server(kind)
                ),
            );
            p.write("models/m.sql", "SELECT 1 AS n");
            times_out(&p, kind, "model 'm'");
        }
    }
}
