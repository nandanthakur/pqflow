//! The proxy that the tests of lost connections use (`tests/common/cut.rs`), in front of a server
//! that gives everyone a long answer.

use crate::common::cut::Proxy;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const ANSWER: usize = 200_000;

/// The URL of the server. It ends with the process.
fn server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            // The proxy hangs up in the middle of it.
            let _ = client.unwrap().write_all(&[1; ANSWER]);
        }
    });
    format!("test://user:password@{address}/db")
}

fn address(proxy: &Proxy, connection: &str) -> SocketAddr {
    let url = proxy.url(connection);
    let place = url.split(['@', '/']).nth(3).unwrap();
    place.parse().unwrap()
}

/// How much of the answer arrives.
fn read(mut client: TcpStream) -> usize {
    let (mut buffer, mut all) = ([0; 16 * 1024], 0);
    while let Ok(read @ 1..) = client.read(&mut buffer) {
        all += read;
    }
    all
}

/// A process that another test starts has a copy of every socket for a moment.
#[test]
fn a_proxy_that_is_gone_for_no_time_answers_while_processes_start() {
    const CUTS: u32 = 300;
    let connection = server();
    let proxy = Proxy::new(&connection, CUTS, Duration::ZERO);
    let address = address(&proxy, &connection);
    let is_done = AtomicBool::new(false);
    let failed = std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !is_done.load(Ordering::SeqCst) {
                    std::process::Command::new("true").status().unwrap();
                }
            });
        }
        let failed = (0..CUTS).find_map(|_| match TcpStream::connect(address).map(read) {
            Ok(ANSWER) => Some("an answer was not cut".to_string()),
            Ok(_) => None,
            Err(e) => Some(e.to_string()),
        });
        is_done.store(true, Ordering::SeqCst);
        failed
    });
    assert_eq!((failed, proxy.left()), (None, 0));
}

#[test]
fn a_proxy_that_is_gone_refuses_connections_and_keeps_its_port() {
    let connection = server();
    let proxy = Proxy::new(&connection, 1, Duration::from_millis(500));
    let address = address(&proxy, &connection);
    let until = Instant::now() + Duration::from_secs(30);
    // Many connections at once would fill the listener's queue, where one waits for a second.
    let pause = || {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(5));
    };
    let client = TcpStream::connect(address).unwrap();
    while proxy.left() > 0 {
        pause();
    }
    // With an answer that nobody read, this resets the connection. One that is closed in order
    // stays for a minute, and the port with it.
    drop(client);
    // Until the proxy is gone it can still take a connection, or reset one.
    while !TcpStream::connect(address).is_err_and(|e| e.kind() == ErrorKind::ConnectionRefused) {
        pause();
    }
    let other = tokio::net::TcpSocket::new_v4().unwrap();
    let taken = other.bind(address).map_err(|e| e.kind());
    assert_eq!(taken, Err(ErrorKind::AddrInUse));
    drop(other);
    let client = loop {
        match TcpStream::connect(address) {
            Ok(client) => break client,
            Err(_) => pause(),
        }
    };
    assert_eq!(read(client), ANSWER);
}
