//! `CLIENT PAUSE` holds back commands without losing or reordering them.

mod common;

use std::time::{Duration, Instant};

use common::{Client, start};
use mq_kv::server::Config;

#[test]
fn writes_wait_and_reads_do_not() {
    let addr = start(Config::default);
    let (mut admin, mut writer) = (Client::new(addr), Client::new(addr));
    writer.run("SET k old");
    assert_eq!(admin.run("CLIENT PAUSE 60000 WRITE"), "+OK");

    // What comes after a write waits with it, so that replies stay in order.
    writer.send("GET k");
    writer.send("SET k new");
    writer.send("GET k");
    assert_eq!(writer.read(), "old");
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(admin.run("GET k"), "old");

    assert_eq!(admin.run("CLIENT UNPAUSE"), "+OK");
    assert_eq!(writer.read(), "+OK");
    assert_eq!(writer.read(), "new");
}

#[test]
fn a_transaction_waits_only_if_it_writes() {
    let addr = start(Config::default);
    let (mut admin, mut client, mut late) =
        (Client::new(addr), Client::new(addr), Client::new(addr));
    late.run("MULTI");
    late.run("SET k v");
    admin.run("CLIENT PAUSE 60000 WRITE");

    client.run("MULTI");
    client.run("GET k");
    assert_eq!(client.run("EXEC"), "[$-1]");

    late.send("EXEC");
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(admin.run("EXISTS k"), ":0");
    admin.run("CLIENT UNPAUSE");
    assert_eq!(late.read(), "[+OK]");
}

#[test]
fn a_pause_of_everything_ends_by_itself_or_when_told() {
    let addr = start(Config::default);
    let (mut admin, mut client) = (Client::new(addr), Client::new(addr));
    let begun = Instant::now();
    admin.run("CLIENT PAUSE 300");
    assert_eq!(client.run("PING"), "+PONG");
    let took = begun.elapsed();
    assert!(took >= Duration::from_millis(290), "{took:?}");
    assert!(took < Duration::from_secs(5), "{took:?}");

    admin.run("CLIENT PAUSE 60000 ALL");
    client.send("PING");
    // A shorter one does not cut it short.
    let mut other = Client::new(addr);
    assert_eq!(other.run("CLIENT UNPAUSE"), "+OK");
    assert_eq!(client.read(), "+PONG");
}

#[test]
fn what_a_pause_takes() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);

    for wrong in [
        "CLIENT PAUSE",
        "CLIENT PAUSE x",
        "CLIENT PAUSE -1",
        "CLIENT PAUSE 1 SOME",
        "CLIENT PAUSE 1 ALL x",
    ] {
        assert!(client.run(wrong).starts_with("-ERR"), "{wrong}");
    }

    client.run("ACL SETUSER weak on >pw ~* +@all -@admin");
    client.run("AUTH weak pw");
    assert!(client.run("CLIENT PAUSE 1").starts_with("-NOPERM"));
    assert!(client.run("CLIENT UNPAUSE").starts_with("-NOPERM"));
}
