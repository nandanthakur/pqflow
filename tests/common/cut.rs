//! A server whose connection breaks: a proxy in front of it, which hangs up in the middle of an
//! answer and is then gone for a while, or stops in the middle of it and says nothing more.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpSocket;

/// More than the columns of a table take, and less than its rows.
const CUT_AFTER: usize = 100_000;

pub struct Proxy {
    address: SocketAddr,
    left: Arc<AtomicU32>,
}

impl Proxy {
    /// In front of the server of the URL `connection`. It cuts the first `cuts` answers that are
    /// long, and refuses connections for `gone` after each. Without a `gone` it never stops
    /// listening.
    pub fn new(connection: &str, cuts: u32, gone: Duration) -> Self {
        Self::start(connection, cuts, gone, false)
    }

    /// In front of the server of the URL `connection`. The first `stalls` answers that are long
    /// stop in the middle, and their connections stay open.
    pub fn stalling(connection: &str, stalls: u32) -> Self {
        Self::start(connection, stalls, Duration::ZERO, true)
    }

    fn start(connection: &str, cuts: u32, gone: Duration, stays: bool) -> Self {
        let server = place(connection).to_string();
        let port = reserve();
        let address = port.local_addr().unwrap();
        let mut listener = listen(address);
        let left = Arc::new(AtomicU32::new(cuts));
        let cuts = left.clone();
        // It ends with the process, as the threads of each connection do.
        std::thread::spawn(move || {
            let _port = port;
            let is_cut = Arc::new(AtomicBool::new(false));
            loop {
                if is_cut.swap(false, Ordering::SeqCst) && !gone.is_zero() {
                    drop(listener);
                    std::thread::sleep(gone);
                    listener = listen(address);
                }
                match listener.accept() {
                    Ok((client, _)) => connect(client, &server, &cuts, &is_cut, stays),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        });
        Self { address, left }
    }

    /// `connection` with the address of the proxy.
    pub fn url(&self, connection: &str) -> String {
        connection.replace(place(connection), &self.address.to_string())
    }

    /// How many answers it would still cut.
    pub fn left(&self) -> u32 {
        self.left.load(Ordering::SeqCst)
    }
}

/// `host:port` of `type://user:password@host:port/database`.
fn place(connection: &str) -> &str {
    let after_login = connection.rsplit_once('@').unwrap().1;
    after_login.split(['/', '?']).next().unwrap()
}

/// A port that nobody else gets while this lives. It never listens, so connections are refused
/// unless a listener shares the port, which both have to allow. A `TcpListener` does.
fn reserve() -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    socket
}

/// Listens on a reserved port. Its `accept` doesn't wait, so that it can be closed.
fn listen(address: SocketAddr) -> TcpListener {
    let listener = loop {
        match TcpListener::bind(address) {
            Ok(listener) => break listener,
            // A process that another test is starting has a copy of the listener that was closed,
            // until it runs its program.
            Err(e) if e.kind() == ErrorKind::AddrInUse => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("{e}"),
        }
    };
    listener.set_nonblocking(true).unwrap();
    listener
}

fn connect(
    client: TcpStream,
    server: &str,
    left: &Arc<AtomicU32>,
    is_cut: &Arc<AtomicBool>,
    stays: bool,
) {
    client.set_nonblocking(false).unwrap();
    let server = TcpStream::connect(server).unwrap();
    let (from, to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    std::thread::spawn(move || pass(from, to, |_| false));
    let (left, is_cut) = (left.clone(), is_cut.clone());
    std::thread::spawn(move || {
        pass(server, client, |passed| {
            let one_less = |left: u32| left.checked_sub(1);
            let cut = passed > CUT_AFTER
                && left
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, one_less)
                    .is_ok();
            if cut && stays {
                // Until the process ends.
                loop {
                    std::thread::park();
                }
            }
            if cut {
                is_cut.store(true, Ordering::SeqCst);
            }
            cut
        });
    });
}

fn pass(mut from: TcpStream, mut to: TcpStream, cut: impl Fn(usize) -> bool) {
    let (mut buffer, mut passed) = ([0; 16 * 1024], 0);
    while let Ok(read @ 1..) = from.read(&mut buffer) {
        passed += read;
        if cut(passed) || to.write_all(&buffer[..read]).is_err() {
            break;
        }
    }
    // Either may be closed already.
    let _ = from.shutdown(Shutdown::Both);
    let _ = to.shutdown(Shutdown::Both);
}
