//! A server on a free port and a client for it.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use mq_kv::server::{Config, Store};

/// Held while looking for a port, and while starting a server. On macOS a socket
/// is not marked as private to its process in the moment it is made, so a server
/// started just then would inherit it, and keep the port taken.
static STARTING: Mutex<()> = Mutex::new(());

/// Waits for a turn to start a process.
pub fn starting() -> MutexGuard<'static, ()> {
    // A test that failed holding it left nothing half done.
    STARTING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How many ports each run of a test file has to itself.
const PORTS: u16 = 100;

/// The first of the ports that are this run's. Below those that systems give to
/// outgoing connections: one of those could take it before its server does, or
/// while its server is down.
///
/// Listening on the first claims the rest: without that, another run could be
/// given the port of a server that is down, or about to start.
fn claimed() -> u16 {
    static CLAIM: OnceLock<TcpListener> = OnceLock::new();
    let claim = CLAIM.get_or_init(|| {
        (10_000..30_000)
            .step_by(PORTS.into())
            .find_map(|port| TcpListener::bind(("127.0.0.1", port)).ok())
            .expect("no ports are left")
    });
    claim.local_addr().unwrap().port()
}

/// An address no other server gets.
pub fn free_addr() -> SocketAddr {
    static NEXT: AtomicU16 = AtomicU16::new(1);
    let _alone = starting();

    loop {
        let nth = NEXT.fetch_add(1, Ordering::Relaxed);
        assert!(nth < PORTS, "one run needs more ports");

        if let Ok(listener) = TcpListener::bind(("127.0.0.1", claimed() + nth)) {
            return listener.local_addr().unwrap();
        }
    }
}

/// Serves `store` on a free port in the background.
pub fn serve(store: impl FnOnce() -> Store + Send + 'static) -> SocketAddr {
    let listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || mq_kv::server::run(listener, store()));
    addr
}

/// The threads that `MQKV_TEST_IO_THREADS` asks for, to run the same tests with
/// connections dealt out to them.
fn io_threads() -> Option<NonZeroUsize> {
    let wanted = std::env::var("MQKV_TEST_IO_THREADS").ok()?;
    Some(wanted.parse().expect("a number of threads"))
}

/// Serves a new store.
pub fn start(config: impl FnOnce() -> Config + Send + 'static) -> SocketAddr {
    serve(|| {
        let mut config = config();
        config.io_threads = io_threads().unwrap_or(config.io_threads);
        Store::new(config)
    })
}

/// An empty directory for one test.
pub fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mq-kv-test-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A connection to a test server.
pub struct Client(BufReader<TcpStream>);

impl Client {
    /// Connects to `addr`.
    pub fn new(addr: SocketAddr) -> Self {
        Self::from(TcpStream::connect(addr).unwrap())
    }

    /// A client on a connection that there is.
    pub fn from(stream: TcpStream) -> Self {
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Self(BufReader::new(stream))
    }

    /// Reads one reply, as text.
    pub fn read(&mut self) -> String {
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        let line = line.trim_end().to_string();
        let count = |s: &str| s.parse::<i64>().unwrap();

        match line.split_at_checked(1) {
            Some(("$", n)) if count(n) >= 0 => {
                let mut body = vec![0; count(n) as usize + 2];
                self.0.read_exact(&mut body).unwrap();
                String::from_utf8_lossy(&body[..body.len() - 2]).into_owned()
            }
            Some(("*", n)) if count(n) >= 0 => {
                let items: Vec<String> = (0..count(n)).map(|_| self.read()).collect();
                format!("[{}]", items.join(" "))
            }
            _ => line,
        }
    }

    /// Reads one bulk reply as it is, `None` if it is something else.
    pub fn read_bytes(&mut self) -> Option<Vec<u8>> {
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        let length: usize = line.trim_end().strip_prefix('$')?.parse().ok()?;
        let mut body = vec![0; length + 2];
        self.0.read_exact(&mut body).unwrap();
        body.truncate(length);
        Some(body)
    }

    /// Sends a command whose arguments have no spaces.
    pub fn run(&mut self, command: &str) -> String {
        self.send(command);
        self.read()
    }

    /// As `run`, for a reply of one line, or `None` if the connection is lost.
    pub fn try_run(&mut self, command: &str) -> Option<String> {
        let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.as_bytes().to_vec()).collect();
        let mut out = Vec::new();
        mq_kv::resp::encode_command(&args, &mut out);
        self.0.get_mut().write_all(&out).ok()?;
        let mut line = String::new();
        self.0.read_line(&mut line).ok()?;
        line.ends_with('\n').then(|| line.trim_end().to_string())
    }

    /// Sends a command without waiting for its reply.
    pub fn send(&mut self, command: &str) {
        self.send_args(&command.split(' ').collect::<Vec<_>>());
    }

    /// Sends a command whose arguments may have spaces.
    pub fn send_args(&mut self, args: &[&str]) {
        let args: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
        let mut out = Vec::new();
        mq_kv::resp::encode_command(&args, &mut out);
        self.0.get_mut().write_all(&out).unwrap();
    }

    /// As `send_args`, but tells whether the connection took it.
    pub fn try_send_args(&mut self, args: &[&str]) -> bool {
        let args: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
        let mut out = Vec::new();
        mq_kv::resp::encode_command(&args, &mut out);
        self.0.get_mut().write_all(&out).is_ok()
    }

    /// Sends `bytes` as they are.
    pub fn write(&mut self, bytes: &[u8]) {
        self.0.get_mut().write_all(bytes).unwrap();
    }

    /// Repeats `command` until the reply satisfies `want`.
    pub fn until(&mut self, command: &str, want: impl Fn(&str) -> bool) -> String {
        let started = Instant::now();

        loop {
            let reply = self.run(command);

            if want(&reply) {
                return reply;
            }

            assert!(started.elapsed() < Duration::from_secs(10), "{reply}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Reads and throws away `bytes`.
    pub fn skip(&mut self, bytes: usize) {
        self.0.read_exact(&mut vec![0; bytes]).unwrap();
    }

    /// Whether the server has closed the connection.
    pub fn closed(&mut self) -> bool {
        let mut rest = Vec::new();
        self.0.read_to_end(&mut rest).is_ok()
    }
}

/// Starts the program on a free port, after `args`, and waits until it serves.
pub fn program(args: &[&str]) -> (Child, Client) {
    let addr = free_addr();
    let mut child = {
        let _alone = starting();
        Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .args(args)
            .args(io_threads().map(|n| format!("--io-threads={n}")))
            .arg(addr.to_string())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().contains("listening on")));
    // The rest is still read, so that writing it cannot fail.
    std::thread::spawn(move || lines.for_each(drop));
    (child, Client::new(addr))
}
