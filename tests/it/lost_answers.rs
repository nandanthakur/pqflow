//! Saving the remote run state when the answer to a put is lost. The object store
//! client then sends the put again, and the store refuses it because of the first
//! one. Needs the real S3 client, so these tests talk to a small server of their own.

use crate::common::TempProject;
use datafusion::prelude::SessionContext;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use pqflow::internals::location::{register_object_stores, use_store, Location, Scheme};
use pqflow::internals::state::{State, StateFile};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// What happens to the next put, once it is stored.
enum Next {
    LoseAnswer,
    /// Another run also replaces the object before the client tries again.
    LoseAnswerThenReplace(&'static str),
}

/// The only object of the bucket, and what was asked of it.
#[derive(Default)]
struct Bucket {
    text: Option<String>,
    next: Option<Next>,
    /// The status of every put, in order.
    puts: Vec<u16>,
}

impl Bucket {
    /// An ETag that depends on the content alone, like S3's.
    fn etag(&self) -> Option<String> {
        let mut hasher = DefaultHasher::new();
        self.text.as_ref()?.hash(&mut hasher);
        Some(format!("\"{:x}\"", hasher.finish()))
    }
}

/// A server for one object that does conditional puts, and the state file in it.
struct Server {
    bucket: Arc<Mutex<Bucket>>,
    ctx: SessionContext,
    root: Location,
}

impl Server {
    /// `name` is a bucket name no other test uses.
    fn start(name: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let bucket: Arc<Mutex<Bucket>> = Arc::default();
        let shared = bucket.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                serve(stream, &shared);
            }
        });
        let store = AmazonS3Builder::new()
            .with_endpoint(format!("http://127.0.0.1:{port}"))
            .with_allow_http(true)
            .with_region("us-east-1")
            .with_bucket_name(name)
            .with_skip_signature(true)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .unwrap();
        use_store(Scheme::S3, name, Arc::new(store));
        let ctx = SessionContext::new();
        let root = Location::parse(Path::new("."), &format!("s3://{name}/out")).unwrap();
        register_object_stores(&ctx, [&root]).unwrap();
        Self { bucket, ctx, root }
    }

    async fn open(&self) -> (StateFile, State) {
        StateFile::open(&self.ctx, &self.root, true).await.unwrap()
    }

    fn next(&self, next: Next) {
        self.bucket.lock().unwrap().next = Some(next);
    }

    fn puts(&self) -> Vec<u16> {
        self.bucket.lock().unwrap().puts.clone()
    }

    fn text(&self) -> Option<String> {
        self.bucket.lock().unwrap().text.clone()
    }
}

fn state_with_output(model: &str) -> State {
    let dir = TempProject::new();
    dir.write(
        "state.toml",
        &format!("version = 1\n[outputs]\n{model} = [\"1.parquet\"]\n"),
    );
    State::load(&dir.path().join("state.toml")).unwrap()
}

/// Answer one request and close the connection.
fn serve(mut stream: TcpStream, bucket: &Mutex<Bucket>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut lines = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        match line.trim() {
            "" => break,
            line => lines.push(line.to_string()),
        }
    }
    let header = |name: &str| {
        lines.iter().find_map(|line| {
            let (found, value) = line.split_once(':')?;
            found
                .eq_ignore_ascii_case(name)
                .then(|| value.trim().to_string())
        })
    };
    let length = header("content-length").map_or(0, |n| n.parse().unwrap());
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();

    let mut bucket = bucket.lock().unwrap();
    let mut answer = String::new();
    let status = if lines[0].starts_with("PUT ") {
        let etag = bucket.etag();
        let refused = match header("if-match") {
            Some(expected) => etag != Some(expected),
            None => header("if-none-match").is_some() && etag.is_some(),
        };
        let status = if refused { 412 } else { 200 };
        bucket.puts.push(status);
        if !refused {
            bucket.text = Some(String::from_utf8(body).unwrap());
            match bucket.next.take() {
                Some(Next::LoseAnswer) => return,
                Some(Next::LoseAnswerThenReplace(text)) => {
                    bucket.text = Some(text.to_string());
                    return;
                }
                None => {}
            }
        }
        status
    } else {
        match &bucket.text {
            Some(text) => {
                answer.clone_from(text);
                200
            }
            None => 404,
        }
    };
    let etag = bucket.etag().map(|tag| format!("ETag: {tag}\r\n"));
    let _ = write!(
        stream,
        "HTTP/1.1 {status} Status\r\n{}\
         Last-Modified: Thu, 24 Dec 2026 12:00:00 GMT\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{answer}",
        etag.unwrap_or_default(),
        answer.len(),
    );
}

#[tokio::test]
async fn a_save_whose_answer_was_lost_is_no_overlap() {
    let server = Server::start("lost-answer");
    let (mut file, state) = server.open().await;

    // The put that creates the object, then one that updates it.
    server.next(Next::LoseAnswer);
    file.save(&server.ctx, &state).await.unwrap();
    assert_eq!(server.puts(), [200, 412]);
    server.next(Next::LoseAnswer);
    let changed = state_with_output("a");
    file.save(&server.ctx, &changed).await.unwrap();
    assert_eq!(server.puts(), [200, 412, 200, 412]);
    assert_eq!(server.open().await.1, changed);

    // The version it goes on from is the one it wrote.
    let last = state_with_output("b");
    file.save(&server.ctx, &last).await.unwrap();
    assert_eq!(server.puts(), [200, 412, 200, 412, 200]);
    assert_eq!(server.open().await.1, last);
    assert!(file.conditional() && !file.warned());
}

#[tokio::test]
async fn an_overlap_right_after_a_lost_answer_is_still_detected() {
    let server = Server::start("lost-answer-overlap");
    let (mut file, state) = server.open().await;

    let other = "version = 1\n# another run\n";
    server.next(Next::LoseAnswerThenReplace(other));
    let err = file.save(&server.ctx, &state).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("two runs overlapped"),
        "{err:#}"
    );
    assert_eq!(server.puts(), [200, 412]);
    assert_eq!(server.text().as_deref(), Some(other));
}

#[tokio::test]
async fn another_runs_identical_state_is_still_an_overlap() {
    let server = Server::start("lost-answer-identical");
    let (mut first, state) = server.open().await;
    let (mut second, _) = server.open().await;

    // Two runs that start on an empty output_dir both save an empty state
    // before they build. The second must stop there, not go on to build.
    first.save(&server.ctx, &state).await.unwrap();
    let err = second.save(&server.ctx, &state).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("two runs overlapped"),
        "{err:#}"
    );

    // Nor may a run that read the object replace another's identical save of it.
    let (mut third, _) = server.open().await;
    let (mut fourth, _) = server.open().await;
    third.save(&server.ctx, &state).await.unwrap();
    let err = fourth.save(&server.ctx, &state).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("two runs overlapped"),
        "{err:#}"
    );
}
