//! Azure may accept a copy and finish it later, and fails it if the source is deleted
//! before that. Azurite always copies at once, so these tests run pqflow against a small
//! server that follows what Microsoft documents for `Copy Blob`.

use crate::common::{write_events, TempProject};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard};

/// How the server answers a request to copy.
#[derive(Clone, Copy, Default)]
enum Copies {
    #[default]
    AtOnce,
    /// `pending`; done when the copy has been asked about this many times.
    After(u32),
    /// `pending`, then this status, with the reason Azure gives.
    EndAs(&'static str, &'static str),
}

struct Copy {
    source: String,
    status: &'static str,
    reason: &'static str,
    /// What happens next, while the status is `pending`.
    then: Copies,
}

#[derive(Default)]
struct Blob {
    bytes: Vec<u8>,
    version: usize,
    copy: Option<Copy>,
}

#[derive(Default)]
struct Container {
    blobs: BTreeMap<String, Blob>,
    copies: Copies,
    /// `<method> <blob>` of every request for a blob, and then `COPY <blob>` for a copy.
    requests: Vec<String>,
}

impl Container {
    fn put(&mut self, key: &str, bytes: Vec<u8>, copy: Option<Copy>) {
        let version = self.requests.len();
        self.blobs.insert(
            key.to_string(),
            Blob {
                bytes,
                version,
                copy,
            },
        );
    }

    /// While a copy is pending there is an empty blob at `to`, whatever was there before.
    fn copy(&mut self, source: String, to: &str) {
        let (bytes, status) = match self.copies {
            Copies::AtOnce => (self.blobs[&source].bytes.clone(), "success"),
            _ => (Vec::new(), "pending"),
        };
        let copy = Copy {
            source,
            status,
            reason: "",
            then: self.copies,
        };
        self.put(to, bytes, Some(copy));
    }

    /// Let the pending copy to `key` go on by one step.
    fn advance(&mut self, key: &str) {
        let Some(copy) = self.blobs.get_mut(key).and_then(|b| b.copy.as_mut()) else {
            return;
        };
        if copy.status != "pending" {
            return;
        }
        match copy.then {
            Copies::After(polls) if polls > 1 => copy.then = Copies::After(polls - 1),
            Copies::EndAs(status, reason) => (copy.status, copy.reason) = (status, reason),
            _ => {
                let source = copy.source.clone();
                let bytes = self.blobs.get(&source).map(|b| b.bytes.clone());
                let blob = self.blobs.get_mut(key).unwrap();
                let copy = blob.copy.as_mut().unwrap();
                match bytes {
                    Some(bytes) => (blob.bytes, copy.status) = (bytes, "success"),
                    None => {
                        copy.status = "failed";
                        copy.reason =
                            "404 ResourceNotFound \"Copy failed when reading the source.\"";
                    }
                }
            }
        }
    }
}

struct Request {
    method: String,
    /// The path without the container, and the query.
    key: String,
    query: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Request {
    fn read(stream: &TcpStream) -> Option<Self> {
        let mut reader = BufReader::new(stream);
        let mut lines = Vec::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).ok()? == 0 {
                return None;
            }
            match line.trim() {
                "" => break,
                line => lines.push(line.to_string()),
            }
        }
        let mut first = lines[0].split(' ');
        let method = first.next()?.to_string();
        let (path, query) = first
            .next()
            .map(|url| url.split_once('?').unwrap_or((url, "")))?;
        let mut request = Self {
            method,
            key: blob_of(path),
            query: query.replace("%2F", "/"),
            headers: lines[1..]
                .iter()
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
                .collect(),
            body: Vec::new(),
        };
        let length = request
            .header("content-length")
            .map_or(0, |n| n.parse().unwrap());
        request.body = vec![0; length];
        reader.read_exact(&mut request.body).ok()?;
        Some(request)
    }

    fn header(&self, name: &str) -> Option<&str> {
        let (_, value) = self.headers.iter().find(|(found, _)| found == name)?;
        Some(value)
    }
}

/// `out/m.parquet` of `/test/out/m.parquet` or of the whole URL.
fn blob_of(url: &str) -> String {
    let key = url.split_once("/test").map_or("", |(_, key)| key);
    key.trim_start_matches('/').to_string()
}

struct Answer {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl Answer {
    fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    fn with(mut self, name: &'static str, value: impl ToString) -> Self {
        self.headers.push((name, value.to_string()));
        self
    }

    fn of(status: u16, blob: &Blob) -> Self {
        let answer = Self::new(status)
            .with("ETag", format!("\"{}\"", blob.version))
            .with("Last-Modified", "Thu, 24 Dec 2026 12:00:00 GMT");
        let Some(copy) = &blob.copy else {
            return answer;
        };
        let answer = answer
            .with("x-ms-copy-id", format!("copy-{}", blob.version))
            .with("x-ms-copy-status", copy.status);
        match copy.reason {
            "" => answer,
            reason => answer.with("x-ms-copy-status-description", reason),
        }
    }
}

fn answer(request: &Request, container: &mut Container) -> Answer {
    let key = &request.key;
    if !key.is_empty() {
        container.requests.push(format!("{} {key}", request.method));
    }
    match request.method.as_str() {
        "PUT" => {
            assert!(!request.query.contains("comp="), "blocks are not supported");
            let now = container
                .blobs
                .get(key)
                .map(|b| format!("\"{}\"", b.version));
            let refused = match request.header("if-match") {
                Some(expected) => now.as_deref() != Some(expected),
                None => request.header("if-none-match").is_some() && now.is_some(),
            };
            if refused {
                return Answer::new(412);
            }
            match request.header("x-ms-copy-source") {
                Some(source) => {
                    container.requests.push(format!("COPY {key}"));
                    container.copy(blob_of(source), key);
                    Answer::of(202, &container.blobs[key])
                }
                None => {
                    container.put(key, request.body.clone(), None);
                    Answer::of(201, &container.blobs[key])
                }
            }
        }
        "POST" => delete_batch(request, container),
        "GET" if request.query.contains("comp=list") => list(request, container),
        _ => {
            container.advance(key);
            let Some(blob) = container.blobs.get(key) else {
                return Answer::new(404);
            };
            let size = blob.bytes.len();
            let range = request
                .header("x-ms-range")
                .or_else(|| request.header("range"))
                .and_then(|range| range.strip_prefix("bytes=")?.split_once('-'));
            let Some((start, end)) = range else {
                let mut answer = Answer::of(200, blob);
                answer.body.clone_from(&blob.bytes);
                return answer;
            };
            let start: usize = start.parse().unwrap();
            let end = end.parse().map_or(size, |last: usize| size.min(last + 1));
            let mut answer = Answer::of(206, blob).with(
                "Content-Range",
                format!("bytes {start}-{}/{size}", end.saturating_sub(1)),
            );
            answer.body = blob.bytes[start..end].to_vec();
            answer
        }
    }
}

/// The deletes of a batch: one part each, answered in the same order.
fn delete_batch(request: &Request, container: &mut Container) -> Answer {
    let body = String::from_utf8(request.body.clone()).unwrap();
    let deletes = body.lines().filter_map(|line| line.strip_prefix("DELETE "));
    let mut parts = String::new();
    for (n, delete) in deletes.enumerate() {
        let key = blob_of(delete.split(' ').next().unwrap());
        let status = match container.blobs.remove(&key) {
            Some(_) => "202 Accepted",
            None => "404 Not Found",
        };
        container.requests.push(format!("DELETE {key}"));
        parts += &format!(
            "--batch\r\nContent-Type: application/http\r\nContent-ID: {n}\r\n\r\n\
             HTTP/1.1 {status}\r\n\r\n\r\n"
        );
    }
    let mut answer = Answer::new(202).with("Content-Type", "multipart/mixed; boundary=batch");
    answer.body = format!("{parts}--batch--\r\n").into_bytes();
    answer
}

fn list(request: &Request, container: &Container) -> Answer {
    assert!(!request.query.contains("delimiter="), "not supported");
    let prefix = request
        .query
        .split('&')
        .find_map(|pair| pair.strip_prefix("prefix="))
        .unwrap_or_default();
    let blobs: String = container
        .blobs
        .iter()
        .filter(|(key, _)| key.starts_with(prefix))
        .map(|(key, blob)| {
            format!(
                "<Blob><Name>{key}</Name><Properties>\
                 <Last-Modified>Thu, 24 Dec 2026 12:00:00 GMT</Last-Modified>\
                 <Etag>\"{}\"</Etag><Content-Length>{}</Content-Length>\
                 <Content-Type>application/octet-stream</Content-Type></Properties></Blob>",
                blob.version,
                blob.bytes.len()
            )
        })
        .collect();
    let mut answer = Answer::new(200);
    answer.body = format!(
        "<EnumerationResults><Blobs>{blobs}</Blobs><NextMarker></NextMarker></EnumerationResults>"
    )
    .into_bytes();
    answer
}

/// Answer one request and close the connection.
fn serve(mut stream: TcpStream, container: &Mutex<Container>) {
    let Some(request) = Request::read(&stream) else {
        return;
    };
    let answer = answer(&request, &mut container.lock().unwrap());
    let headers: String = answer
        .headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    let _ = write!(
        stream,
        "HTTP/1.1 {} Status\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
        answer.status,
        answer.body.len(),
    );
    if request.method != "HEAD" {
        let _ = stream.write_all(&answer.body);
    }
}

/// A project whose model `m` is written to a container of its own.
struct Project {
    project: TempProject,
    container: Arc<Mutex<Container>>,
    port: u16,
}

const TABLE: &str = "SELECT id, ts FROM events";
const INCREMENTAL: &str =
    "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\nSELECT id, ts FROM events";

impl Project {
    async fn new(model: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let container: Arc<Mutex<Container>> = Arc::default();
        let shared = container.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let shared = shared.clone();
                std::thread::spawn(move || serve(stream, &shared));
            }
        });
        let project = TempProject::new();
        project.write(
            "pqflow.toml",
            "output_dir = \"az://test/out\"\n[sources]\nevents = \"data/events.parquet\"\n",
        );
        project.write("models/m.sql", model);
        write_events(&project, &[(1, 1, "SE")]).await;
        let project = Self {
            project,
            container,
            port,
        };
        project.pqflow(&["run"]).unwrap();
        assert_eq!(project.ids(), "ids=1.");
        write_events(&project.project, &[(1, 1, "SE"), (2, 2, "DK")]).await;
        project.container().requests.clear();
        project
    }

    fn container(&self) -> MutexGuard<'_, Container> {
        self.container.lock().unwrap()
    }

    /// The output of a command, or what it printed when it failed.
    fn pqflow(&self, args: &[&str]) -> Result<String, String> {
        let endpoint = format!("http://127.0.0.1:{}", self.port);
        let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
            .arg("--project")
            .arg(self.project.path())
            .args(args)
            .env_remove("AZURE_STORAGE_USE_EMULATOR")
            .env("AZURE_STORAGE_ACCOUNT_NAME", "test")
            .env("AZURE_STORAGE_ENDPOINT", endpoint)
            .env("AZURE_ALLOW_HTTP", "true")
            .env("AZURE_SKIP_SIGNATURE", "true")
            .output()
            .unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        match out.status.success() {
            true => Ok(text(&out.stdout)),
            false => Err(text(&out.stderr)),
        }
    }

    /// The ids in the output, as `ids=1,2.`.
    fn ids(&self) -> String {
        let sql = "SELECT 'ids=' || string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) || '.' AS i \
                   FROM m";
        let printed = self.pqflow(&["query", sql]).unwrap();
        let ids = printed.split_whitespace().find(|w| w.starts_with("ids="));
        ids.unwrap_or(&printed).to_string()
    }
}

#[tokio::test]
async fn an_append_is_there_when_azure_copies_it_later() {
    let project = Project::new(INCREMENTAL).await;
    project.container().copies = Copies::After(2);
    project.pqflow(&["run"]).unwrap();
    assert_eq!(project.ids(), "ids=1,2.");
}

#[tokio::test]
async fn a_table_is_there_when_azure_copies_it_later() {
    let project = Project::new(TABLE).await;
    project.container().copies = Copies::After(2);
    project.pqflow(&["run"]).unwrap();
    assert_eq!(project.ids(), "ids=1,2.");
}

#[tokio::test]
async fn an_append_azure_gives_up_on_keeps_the_previous_rows() {
    let project = Project::new(INCREMENTAL).await;
    for (status, reason) in [
        ("failed", "500 OperationCancelled \"The copy failed.\""),
        ("aborted", ""),
    ] {
        project.container().copies = Copies::EndAs(status, reason);
        let error = project.pqflow(&["run"]).unwrap_err();
        assert!(error.contains("model 'm'"), "{error}");
        assert!(
            error.contains(status) && error.contains(reason.trim_matches('"')),
            "{error}"
        );
        assert_eq!(project.ids(), "ids=1.");
    }

    project.container().copies = Copies::AtOnce;
    project.pqflow(&["run"]).unwrap();
    assert_eq!(project.ids(), "ids=1,2.");
}

/// Azure empties the old file when it accepts the copy, so only the next run can help.
#[tokio::test]
async fn a_table_azure_gives_up_on_is_an_error_and_is_built_by_the_next_run() {
    let project = Project::new(TABLE).await;
    project.container().copies = Copies::EndAs("failed", "500 OperationCancelled");
    let error = project.pqflow(&["run"]).unwrap_err();
    assert!(error.contains("500 OperationCancelled"), "{error}");

    project.container().copies = Copies::AtOnce;
    project.pqflow(&["run"]).unwrap();
    assert_eq!(project.ids(), "ids=1,2.");

    // Also when nothing changed since the last run that worked.
    project.container().copies = Copies::EndAs("aborted", "");
    let error = project.pqflow(&["run", "--full"]).unwrap_err();
    assert!(error.contains("aborted"), "{error}");
    project.container().copies = Copies::AtOnce;
    project.pqflow(&["run"]).unwrap();
    assert_eq!(project.ids(), "ids=1,2.");
}

#[tokio::test]
async fn a_copy_done_at_once_is_one_request() {
    let project = Project::new(INCREMENTAL).await;
    project.pqflow(&["run"]).unwrap();
    let requests = project.container().requests.clone();
    let copied = requests
        .iter()
        .position(|r| r.starts_with("COPY "))
        .unwrap();
    // The next request is not about the copy but the save of the state that names it.
    assert_eq!(requests[copied + 1], "PUT out/.pqflow-state.toml");
}
