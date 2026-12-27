//! A web server for the tests of what speaks HTTP.

use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// What an answer says that has no text of its own: no message may have it.
const BODY: &str = "the body may repeat hunter2";

/// The status, the headers, each with its line end, and the body.
type Answer = (u16, String, String);

pub struct Request {
    /// The method and the path with its query.
    pub line: String,
    /// By lower-case name.
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn rows(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).map_or("", String::as_str)
    }

    pub fn key(&self) -> &str {
        self.header("idempotency-key")
    }
}

/// A server on 127.0.0.1 that keeps what it gets. It answers what `answer` and `send` set, in
/// turn, and then 200.
#[derive(Clone)]
pub struct Server {
    port: u16,
    requests: Arc<Mutex<Vec<Request>>>,
    pub answers: Arc<Mutex<VecDeque<Answer>>>,
}

impl Server {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Self {
            port: listener.local_addr().unwrap().port(),
            requests: Arc::default(),
            answers: Arc::default(),
        };
        let shared = server.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                shared.serve(stream);
            }
        });
        server
    }

    pub fn origin(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn answer(&self, status: u16, headers: &str) {
        self.send(status, headers, BODY);
    }

    pub fn send(&self, status: u16, headers: &str, body: &str) {
        let answer = (status, headers.to_string(), body.to_string());
        self.answers.lock().unwrap().push_back(answer);
    }

    pub fn take(&self) -> Vec<Request> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }

    fn serve(&self, mut stream: TcpStream) {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut headers = HashMap::new();
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).unwrap();
            let Some((name, value)) = header.trim().split_once(':') else {
                break;
            };
            let old = headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
            assert!(old.is_none(), "{name} was sent twice");
        }
        // One without a length would be sent in chunks, which some servers refuse.
        let length = match line.starts_with("GET ") {
            true => 0,
            false => headers["content-length"].parse().unwrap(),
        };
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        self.requests.lock().unwrap().push(Request {
            line: line.trim().trim_end_matches(" HTTP/1.1").to_string(),
            headers,
            body,
        });
        let answer = self.answers.lock().unwrap().pop_front();
        let (status, headers, text) =
            answer.unwrap_or_else(|| (200, String::new(), BODY.to_string()));
        let _ = write!(
            stream,
            "HTTP/1.1 {status} Status\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{text}",
            text.len()
        );
    }
}
