//! What a signal does to a running server.

#![cfg(unix)]

mod common;

use std::process::Command;

use common::{program, temp};

#[test]
fn term_and_int_stop_the_server_as_shutdown_does() {
    let dir = temp("signals");
    let log = dir.join("data.aof");
    let args = ["--aof", log.to_str().unwrap(), "--appendfsync", "no"];

    for (round, signal) in ["-TERM", "-INT"].into_iter().enumerate() {
        let (mut child, mut client) = program(&args);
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
