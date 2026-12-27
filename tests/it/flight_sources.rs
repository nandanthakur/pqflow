//! Flight SQL sources, read from a small server each test starts: DataFusion behind the
//! protocol, with a login if the test wants one.
#![cfg(feature = "flight_sql")]

use crate::common::{ClosedPort, TempProject};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery};
use arrow_flight::{
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket,
};
use datafusion::prelude::*;
use futures::{stream, Stream, TryStreamExt};
use prost::Message;
use std::net::SocketAddr;
use std::pin::Pin;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status, Streaming};

const TOKEN: &str = "Bearer flight-token-secret";
/// `reader:hunter2/pw`, as the Basic scheme sends it.
const BASIC: &str = "Basic cmVhZGVyOmh1bnRlcjIvcHc=";

const TABLES: &str = "CREATE TABLE orders (
    id INT, amount DECIMAL(10, 2), placed TIMESTAMP, day DATE, country VARCHAR, tags INT[]
) AS VALUES
    (1, NULL, '2026-01-05T10:00:00.123456789', '2026-01-05', 'DE', [1, 2]),
    (2, 3.25, '2026-01-06T11:30:00', '2026-01-06', 'de', NULL),
    (3, 7.00, NULL, NULL, NULL, []),
    (4, 12345678.90, '2261-12-31T23:59:59', '9999-12-31', 'FR', [3]);
CREATE TABLE empty_table (id INT, note VARCHAR) AS SELECT 1, 'x' WHERE false;
CREATE TABLE big AS SELECT 1 AS id, repeat('x', 6000000) AS note;
CREATE TABLE odd AS SELECT 7 AS \"odd \"\"name\", arrow_cast('a', 'Dictionary(Int32, Utf8)') AS d;
CREATE VIEW fails AS SELECT CAST(country AS INT) AS n FROM orders;
CREATE SCHEMA shop;
CREATE TABLE shop.items AS VALUES (1), (2)";

/// How the server treats a login.
#[derive(Clone, Copy, PartialEq)]
enum Login {
    None,
    /// A handshake gives a token that later requests must have.
    Token,
    /// There is no handshake; every request must have the login.
    Basic,
}

#[derive(Clone)]
struct Engine {
    ctx: SessionContext,
    login: Login,
    /// Sends each table in two parts, as a cluster would.
    parts: usize,
    queries: Arc<Mutex<Vec<String>>>,
}

impl Engine {
    #[allow(clippy::result_large_err)]
    fn check<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let expected = match self.login {
            Login::None => return Ok(()),
            Login::Token => TOKEN,
            Login::Basic => BASIC,
        };
        match request.metadata().get("authorization") {
            Some(sent) if sent == expected => Ok(()),
            sent => Err(Status::unauthenticated(format!("not logged in: {sent:?}"))),
        }
    }
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}

#[tonic::async_trait]
impl FlightSqlService for Engine {
    type FlightService = Engine;

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        if self.login != Login::Token {
            return Err(Status::unimplemented("no handshake"));
        }
        if request.metadata().get("authorization").unwrap() != BASIC {
            return Err(Status::unauthenticated("wrong user or password"));
        }
        let answer = stream::iter([Ok(HandshakeResponse::default())]);
        let mut response: Response<Pin<Box<dyn Stream<Item = _> + Send>>> =
            Response::new(Box::pin(answer));
        response
            .metadata_mut()
            .insert("authorization", TOKEN.parse().unwrap());
        Ok(response)
    }

    async fn get_flight_info_statement(
        &self,
        command: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check(&request)?;
        self.queries.lock().unwrap().push(command.query.clone());
        let plan = self.ctx.sql(&command.query).await.map_err(internal)?;
        let mut info = FlightInfo::new()
            .try_with_schema(plan.schema().as_arrow())
            .map_err(internal)?;
        for part in 0..self.parts {
            let ticket = TicketStatementQuery {
                statement_handle: format!("{part} {}", command.query).into(),
            };
            info = info.with_endpoint(
                FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
            );
        }
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        self.check(&request)?;
        let handle = String::from_utf8(ticket.statement_handle.to_vec()).unwrap();
        let (part, sql) = handle.split_once(' ').unwrap();
        let plan = self.ctx.sql(sql).await.map_err(internal)?;
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let rows = plan.execute_stream().await.map_err(internal)?;
        // The rows of a part are those whose batch has its number.
        let (part, parts) = (part.parse::<usize>().unwrap(), self.parts);
        let mut number = 0;
        let rows = rows
            .map_err(|e| FlightError::Tonic(Box::new(internal(e))))
            .try_filter(move |_| {
                number += 1;
                std::future::ready((number - 1) % parts == part)
            });
        let data = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(rows)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(data)))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

struct Running {
    address: SocketAddr,
    queries: Arc<Mutex<Vec<String>>>,
    _server: Runtime,
}

/// A server that runs until the result is dropped.
fn serve(login: Login, parts: usize) -> Running {
    serve_with(Server::builder(), login, parts)
}

fn serve_with(mut server: Server, login: Login, parts: usize) -> Running {
    let runtime = Runtime::new().unwrap();
    let queries = Arc::default();
    let engine = Engine {
        // One partition, so that every part of a result counts the same batches.
        ctx: SessionContext::new_with_config(
            SessionConfig::new()
                .with_batch_size(1)
                .with_target_partitions(1),
        ),
        login,
        parts,
        queries: Arc::clone(&queries),
    };
    let address = runtime.block_on(async {
        for sql in TABLES.split(";\n") {
            engine.ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = incoming.local_addr().unwrap();
        let server = server.add_service(FlightServiceServer::new(engine));
        tokio::spawn(server.serve_with_incoming(incoming));
        address
    });
    Running {
        address,
        queries,
        _server: runtime,
    }
}

impl Running {
    fn url(&self, login: &str) -> String {
        format!("http://{login}{}", self.address)
    }

    /// A project whose source `t` is `table` of this server and whose model `m` runs `sql`.
    fn project(&self, table: &str, sql: &str) -> TempProject {
        project(&self.url(""), table, sql)
    }
}

fn project(url: &str, table: &str, sql: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        &format!(
            "output_dir = \"out\"\n[sources]\n\
             t = {{ type = \"flight_sql\", connection = \"{url}\", table = \"{table}\" }}\n\
             names = \"names.csv\"\n"
        ),
    );
    p.write("names.csv", "country,name\nDE,Germany\nFR,France\n");
    p.write("models/m.sql", sql);
    p
}

fn cli(p: &TempProject, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pqflow"))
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

fn run(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(o.status.success(), "{}", text(&o));
    text(&o)
}

/// What `pqflow run` prints when it fails.
fn failure(p: &TempProject) -> String {
    let o = cli(p, &["run"]);
    assert!(!o.status.success(), "{}", text(&o));
    text(&o)
}

/// The rows of the model `m`, sorted.
fn rows(p: &TempProject) -> Vec<String> {
    let path = p.path().join("out/m.parquet");
    let read = async {
        let options = ParquetReadOptions::default();
        let ctx = SessionContext::new();
        let table = ctx.read_parquet(path.to_str().unwrap(), options).await;
        table.unwrap().collect().await.unwrap()
    };
    let mut rows = Vec::new();
    for batch in Runtime::new().unwrap().block_on(read) {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|column| {
                datafusion::arrow::util::display::array_value_to_string(column, row).unwrap()
            });
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    rows.sort();
    rows
}

#[test]
fn columns_keep_their_types_and_every_part_is_read() {
    for parts in [1, 3] {
        let server = serve(Login::None, parts);
        let p = server.project("orders", "SELECT * FROM t");
        run(&p);
        assert_eq!(
            rows(&p),
            [
                "1||2026-01-05T10:00:00.123456789|2026-01-05|DE|[1, 2]",
                "2|3.25|2026-01-06T11:30:00|2026-01-06|de|",
                "3|7.00||||[]",
                "4|12345678.90|2261-12-31T23:59:59|9999-12-31|FR|[3]",
            ],
            "{parts} parts"
        );
    }
}

#[test]
fn filters_and_joins_run_here_and_only_the_columns_used_are_selected() {
    let server = serve(Login::None, 1);
    let p = server.project(
        "orders",
        "SELECT id, name FROM t JOIN names USING (country) WHERE day >= DATE '2026-01-05'",
    );
    run(&p);
    assert_eq!(rows(&p), ["1|Germany", "4|France"]);
    let queries = server.queries.lock().unwrap().clone();
    assert_eq!(
        queries.last().unwrap(),
        "SELECT \"id\", \"day\", \"country\" FROM \"orders\""
    );
}

#[test]
fn empty_tables_schemas_counts_and_odd_names_work() {
    let server = serve(Login::None, 1);
    for (table, sql, expected) in [
        ("empty_table", "SELECT * FROM t", vec![]),
        ("empty_table", "SELECT count(*) AS n FROM t", vec!["0"]),
        ("orders", "SELECT count(*) AS n FROM t", vec!["4"]),
        ("shop.items", "SELECT sum(column1) AS n FROM t", vec!["3"]),
        ("odd", "SELECT \"odd \"\"name\" AS n, d FROM t", vec!["7|a"]),
        // More than gRPC takes in one message unless told otherwise.
        ("big", "SELECT length(note) AS n FROM t", vec!["6000000"]),
    ] {
        let p = server.project(table, sql);
        run(&p);
        assert_eq!(rows(&p), expected, "{sql}");
    }
}

#[test]
fn logs_in_for_a_token_or_sends_the_login() {
    for login in [Login::Token, Login::Basic] {
        let server = serve(login, 2);
        let p = project(
            &server.url("reader:hunter2%2Fpw@"),
            "orders",
            "SELECT id FROM t",
        );
        let printed = run(&p);
        assert!(printed.contains("has a password written"), "{printed}");
        assert_eq!(rows(&p), ["1", "2", "3", "4"]);
        let again = run(&p);
        assert!(!again.contains("up to date"), "{again}");
        for args in [&["catalog"][..], &["compile"], &["run", "--explain"]] {
            let o = cli(&p, args);
            assert!(o.status.success(), "{}", text(&o));
            for secret in ["hunter2", "flight-token", "cmVhZGVy", "127.0.0.1"] {
                assert!(!text(&o).contains(secret), "{args:?}: {}", text(&o));
            }
        }
    }
}

#[test]
fn a_refused_login_is_reported_without_the_login() {
    for login in [Login::Token, Login::Basic] {
        let server = serve(login, 1);
        for (user, expected) in [
            ("reader:wrong-secret@", "wrong user or password"),
            ("", "not logged in: None"),
        ] {
            let e = failure(&project(&server.url(user), "orders", "SELECT * FROM t"));
            // The server that takes the login as it is quotes it back.
            let hidden = login == Login::Basic && !user.is_empty();
            let expected = match hidden {
                true => "it is not shown because its text contains the login",
                false => expected,
            };
            assert!(e.contains(expected), "{e}");
            assert!(e.contains("source 't' (flight_sql table 'orders')"), "{e}");
            for secret in ["wrong-secret", "d3Jvbmc", "cmVhZGVy"] {
                assert!(!e.contains(secret), "{e}");
            }
        }
    }
}

#[test]
fn a_missing_table_and_a_failing_query_name_the_source() {
    let server = serve(Login::None, 1);
    let e = failure(&server.project("nope", "SELECT * FROM t"));
    assert!(e.contains("source 't'") && e.contains("nope"), "{e}");
    let e = failure(&server.project("fails", "SELECT * FROM t"));
    assert!(e.contains("source 't'") && e.contains("Cast error"), "{e}");
}

#[test]
fn an_unreachable_server_and_one_without_tls_fail() {
    let server = serve(Login::None, 1);
    let e = failure(&project(
        &format!("https://reader:hunter2@{}", server.address),
        "orders",
        "SELECT * FROM t",
    ));
    assert!(e.contains("could not connect"), "{e}");
    assert!(!e.contains("hunter2"), "{e}");
    let closed = ClosedPort::new();
    let e = failure(&project(
        &format!("http://reader:hunter2@{}", closed.address()),
        "orders",
        "SELECT * FROM t",
    ));
    assert!(e.contains("could not connect"), "{e}");
    assert!(!e.contains("hunter2"), "{e}");
}

/// Needs the `openssl` command, which makes the server's certificate.
#[test]
fn checks_the_certificate_of_a_server_with_tls() {
    let p = TempProject::new();
    p.write(
        "openssl.cnf",
        "[req]\ndistinguished_name = name\nx509_extensions = v3\nprompt = no\n\
         [name]\nCN = localhost\n\
         [v3]\nsubjectAltName = DNS:localhost\nbasicConstraints = critical, CA:FALSE\n",
    );
    let made = Command::new("openssl")
        .args([
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
        ])
        .args([
            "-config",
            "openssl.cnf",
            "-keyout",
            "server.key",
            "-out",
            "server.pem",
        ])
        .current_dir(p.path())
        .output()
        .expect("the openssl command");
    assert!(made.status.success(), "{}", text(&made));
    let read = |name: &str| std::fs::read(p.path().join(name)).unwrap();
    let identity = Identity::from_pem(read("server.pem"), read("server.key"));
    let tls = ServerTlsConfig::new().identity(identity);
    let server = serve_with(Server::builder().tls_config(tls).unwrap(), Login::Token, 1);

    let url = format!(
        "https://reader:hunter2%2Fpw@localhost:{}",
        server.address.port()
    );
    let e = failure(&project(&url, "orders", "SELECT id FROM t"));
    assert!(
        e.contains("certificate") && e.contains("sslrootcert"),
        "{e}"
    );
    assert!(!e.contains("hunter2"), "{e}");
    let ca = p.path().join("server.pem");
    let url = format!("{url}?sslrootcert={}", ca.display());
    let trusting = project(&url, "orders", "SELECT id FROM t");
    run(&trusting);
    assert_eq!(rows(&trusting), ["1", "2", "3", "4"]);
}
