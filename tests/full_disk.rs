//! A log that cannot be written, as on a full disk. The size of a file is
//! limited to make its writes fail.

#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use common::{Client, free_addr, program, starting, temp};

/// Starts the program with files limited to `blocks` KiB.
fn limited(blocks: u32, args: &[&str]) -> (Child, Client) {
    let addr = free_addr();
    let mut child = {
        let _alone = starting();
        Command::new("bash")
            // Ignored, the signal of too large a file leaves the write to fail.
            .args(["-c", "trap '' XFSZ; ulimit -f \"$0\" && exec \"$@\""])
            .arg(blocks.to_string())
            .arg(env!("CARGO_BIN_EXE_mq-kv"))
            .args(args)
            .arg(addr.to_string())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().contains("listening on")));
    std::thread::spawn(move || lines.for_each(drop));
    (child, Client::new(addr))
}

/// Writes until the log takes no more.
fn fill(client: &mut Client) {
    let value = "v".repeat(4000);

    for n in 0.. {
        assert!(n < 100, "the log never filled");
        let reply = client.run(&format!("SET k {value}"));

        if reply.starts_with("-MISCONF") {
            return;
        }

        assert_eq!(reply, "+OK");
    }
}

#[test]
fn writes_are_refused_while_the_log_cannot_take_them() {
    let dir = temp("full-disk");
    let log = dir.join("data.aof");
    let args = ["--aof", log.to_str().unwrap()];
    let (mut child, mut client) = limited(64, &args);
    assert_eq!(client.run("INCR n"), ":1");
    fill(&mut client);

    // Reads go on, and what was answered is still there.
    assert_eq!(client.run("GET n"), "1");
    assert!(client.run("INCR n").starts_with("-MISCONF"));
    assert!(
        client
            .run("INFO persistence")
            .contains("aof_last_write_status:err")
    );
    assert!(client.run("SHUTDOWN").starts_with("-ERR"));

    // A rewrite leaves one value of `k` where there were many.
    client.run("BGREWRITEAOF");
    client.until("INFO persistence", |info| {
        info.contains("aof_last_write_status:ok")
    });
    assert_eq!(client.run("INCR n"), ":2");
    child.kill().unwrap();
    child.wait().unwrap();

    // Nothing is in the log twice, and it has no damage.
    let (mut child, mut client) = program(&args);
    assert_eq!(client.run("GET n"), "2");
    assert_eq!(client.run("STRLEN k"), ":4000");
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn under_always_the_server_stops() {
    let dir = temp("full-disk-always");
    let log = dir.join("data.aof");
    let args = ["--aof", log.to_str().unwrap(), "--appendfsync", "always"];
    let (mut child, mut client) = limited(16, &args);
    let value = "v".repeat(4000);

    while client
        .try_run(&format!("SET k {value}"))
        .is_some_and(|r| r == "+OK")
    {}

    assert!(!child.wait().unwrap().success());
    std::fs::remove_dir_all(dir).unwrap();
}
