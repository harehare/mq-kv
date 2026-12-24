//! A server on a free port and a client for it.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use mq_kv::server::{Config, Store};

/// Serves `store` on a free port in the background.
pub fn serve(store: impl FnOnce() -> Store + Send + 'static) -> SocketAddr {
    let listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || mq_kv::server::run(listener, store()));
    addr
}

/// Serves a new store.
pub fn start(config: impl FnOnce() -> Config + Send + 'static) -> SocketAddr {
    serve(|| Store::new(config()))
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
        let stream = TcpStream::connect(addr).unwrap();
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

    /// Sends a command whose arguments have no spaces.
    pub fn run(&mut self, command: &str) -> String {
        self.send(command);
        self.read()
    }

    /// Sends a command without waiting for its reply.
    pub fn send(&mut self, command: &str) {
        let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.as_bytes().to_vec()).collect();
        let mut out = Vec::new();
        mq_kv::resp::encode_command(&args, &mut out);
        self.0.get_mut().write_all(&out).unwrap();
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

    /// Whether the server has closed the connection.
    pub fn closed(&mut self) -> bool {
        let mut rest = Vec::new();
        self.0.read_to_end(&mut rest).is_ok()
    }
}
