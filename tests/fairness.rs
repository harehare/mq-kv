//! No client keeps the others waiting.

mod common;

#[cfg(unix)]
use std::io::Read;
use std::io::Write;
use std::net::{Shutdown, SocketAddr, TcpStream};

use common::{Client, start};
use mq_kv::resp::encode_command;
use mq_kv::server::Config;

/// `count` times a search through all of the list `long`, and a count of them.
fn searches(count: usize) -> Vec<u8> {
    let mut out = Vec::new();

    for _ in 0..count {
        for command in ["LPOS long none", "INCR searches"] {
            let args = command.split(' ').map(|a| a.as_bytes().to_vec());
            encode_command(&args.collect::<Vec<_>>(), &mut out);
        }
    }

    out
}

/// A client on a server with a list that takes time to search.
fn with_long_list(addr: SocketAddr) -> Client {
    let mut client = Client::new(addr);
    let items = vec!["some-item"; 5000].join(" ");
    client.run(&format!("RPUSH long {items}"));
    client
}

#[test]
fn a_client_that_never_stops_sending_leaves_others_their_turn() {
    let addr = start(Config::default);
    let mut other = with_long_list(addr);
    let greedy = TcpStream::connect(addr).unwrap();
    let mut replies = greedy.try_clone().unwrap();
    let mut requests = greedy.try_clone().unwrap();
    std::thread::spawn(move || std::io::copy(&mut replies, &mut std::io::sink()));
    std::thread::spawn(move || {
        let batch = searches(1000);
        while requests.write_all(&batch).is_ok() {}
    });

    other.until("GET searches", |n| n != "$-1");

    for _ in 0..20 {
        assert_eq!(other.run("PING"), "+PONG");
    }

    greedy.shutdown(Shutdown::Both).unwrap();
}

#[test]
fn what_piled_up_behind_a_wait_leaves_others_their_turn() {
    const COUNT: usize = 2000;
    let addr = start(Config::default);
    let mut other = with_long_list(addr);
    let mut waiting = Client::new(addr);
    waiting.send("BLPOP queue 0");
    other.until("INFO commandstats", |stats| {
        stats.contains("cmdstat_blpop:calls=1,")
    });

    let batch = searches(COUNT);
    waiting.write(&batch);

    other.run("RPUSH queue x");
    let done: usize = other.until("GET searches", |n| n != "$-1").parse().unwrap();
    assert!(done < COUNT, "ran all of it at once");

    // All of it runs in the end, in order.
    assert_eq!(waiting.read(), "[queue x]");

    for n in 1..=COUNT {
        assert_eq!(waiting.read(), "$-1");
        assert_eq!(waiting.read(), format!(":{n}"));
    }
}

// Limits the descriptors with the shell.
#[cfg(unix)]
mod descriptors {
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    use super::common::{free_addr, starting};
    use super::*;

    /// Stopped when a test ends.
    struct Server(Child);

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn connections_wait_for_file_descriptors() {
        let addr = free_addr();
        let alone = starting();
        let child = Command::new("sh")
            .args(["-c", "ulimit -n 20; exec \"$0\" \"$@\""])
            .arg(env!("CARGO_BIN_EXE_mq-kv"))
            .arg(addr.to_string())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        drop(alone);
        let _server = Server(child);
        let started = Instant::now();

        let first = loop {
            match TcpStream::connect(addr) {
                Ok(stream) => break stream,
                Err(e) => assert!(started.elapsed() < Duration::from_secs(10), "{e}"),
            }

            std::thread::sleep(Duration::from_millis(20));
        };

        // More than the server can have at once.
        let mut early: Vec<TcpStream> =
            (0..30).map(|_| TcpStream::connect(addr).unwrap()).collect();
        early.push(first);
        let late = TcpStream::connect(addr).unwrap();
        std::thread::sleep(Duration::from_millis(500));

        // Nobody connects after this, so nothing else tells of `late`.
        drop(early);

        // Others close a connection that there is no descriptor for.
        if cfg!(target_os = "linux") {
            assert_eq!(Client::from(late).run("PING"), "+PONG");
        }

        let started = Instant::now();

        while started.elapsed() < Duration::from_secs(10) {
            let mut stream = TcpStream::connect(addr).unwrap();
            let _ = stream.write_all(b"PING\r\n");
            let mut reply = [0; 7];

            if stream.read_exact(&mut reply).is_ok() {
                return assert_eq!(&reply, b"+PONG\r\n");
            }
        }

        panic!("accepts nobody");
    }
}
