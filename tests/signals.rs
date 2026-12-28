//! What a signal does to a running server.

#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};

use common::{Client, temp};

/// Starts the program, and waits until it serves.
fn start(args: &[&str]) -> (Child, Client) {
    // A port that was free a moment ago.
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(args)
        .arg(addr.to_string())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().contains("listening on")));
    // The rest is still read, so that writing it cannot fail.
    std::thread::spawn(move || lines.for_each(drop));
    (child, Client::new(addr))
}

#[test]
fn term_and_int_stop_the_server_as_shutdown_does() {
    let dir = temp("signals");
    let log = dir.join("data.aof");
    let args = ["--aof", log.to_str().unwrap(), "--appendfsync", "no"];

    for (round, signal) in ["-TERM", "-INT"].into_iter().enumerate() {
        let (mut child, mut client) = start(&args);
        assert_eq!(client.run("INCR n"), format!(":{}", round + 1));
        let sent = Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
        // Killed by the signal, it would not have succeeded.
        assert!(child.wait().unwrap().success(), "{signal}");
    }

    std::fs::remove_dir_all(dir).unwrap();
}
