//! A primary stops only once its replicas have the writes, or time runs out.

mod common;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use common::{Client, start};
use mq_kv::server::Config;

fn primary(timeout: Duration) -> SocketAddr {
    start(move || Config {
        shutdown_timeout: Some(timeout),
        ..Config::default()
    })
}

/// A connection posing as a replica, so that the test decides when it answers.
fn fake_replica(addr: SocketAddr) -> Client {
    let mut replica = Client::new(addr);
    replica.send("SYNC");
    // The copy ends with this.
    while replica.read() != "[SNAPSHOT-END]" {}
    replica.send("REPLCONF ACK 0");
    replica
}

/// A primary with a write that its replica has not said it has.
fn behind(timeout: Duration) -> (SocketAddr, Client, Client) {
    let addr = primary(timeout);
    let replica = fake_replica(addr);
    let mut client = Client::new(addr);
    client.until("INFO replication", |v| v.contains("connected_slaves:1"));
    assert_eq!(client.run("SET k v"), "+OK");
    (addr, client, replica)
}

#[test]
fn writes_are_held_until_the_replica_has_caught_up() {
    let (addr, mut client, mut replica) = behind(Duration::from_secs(30));
    let mut asker = Client::new(addr);
    asker.send("SHUTDOWN");
    std::thread::sleep(Duration::from_millis(200));

    // Still serving, but nothing changes.
    assert_eq!(client.run("GET k"), "v");
    let mut writer = Client::new(addr);
    writer.send("SET k w");
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(client.run("GET k"), "v");

    replica.send("REPLCONF ACK 1000000000");
    assert!(asker.closed());
    assert!(client.closed());
    assert!(writer.closed());
}

#[test]
fn abort_lets_writes_go_on_and_tells_who_asked() {
    let (addr, mut client, _replica) = behind(Duration::from_secs(30));
    let mut asker = Client::new(addr);
    asker.send("SHUTDOWN");
    // What it sends meanwhile runs only after the answer.
    asker.send("PING");
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(client.run("SHUTDOWN"), "-ERR Shutdown already in progress.");

    let mut writer = Client::new(addr);
    writer.send("SET k w");
    assert_eq!(client.run("SHUTDOWN ABORT"), "+OK");
    assert_eq!(asker.read(), "-ERR Errors trying to SHUTDOWN. Check logs.");
    assert_eq!(asker.read(), "+PONG");
    assert_eq!(writer.read(), "+OK");
    assert_eq!(client.run("GET k"), "w");
    assert_eq!(
        client.run("SHUTDOWN ABORT"),
        "-ERR No shutdown in progress."
    );
}

#[test]
fn a_replica_is_not_waited_for_longer_than_asked() {
    let (_, mut client, _replica) = behind(Duration::from_millis(500));
    let started = Instant::now();
    client.send("SHUTDOWN");
    assert!(client.closed());
    assert!(started.elapsed() >= Duration::from_millis(500));
}

#[test]
fn now_waits_for_no_one() {
    let (_, mut client, _replica) = behind(Duration::from_secs(30));
    let started = Instant::now();
    client.send("SHUTDOWN NOW");
    assert!(client.closed());
    assert!(started.elapsed() < Duration::from_secs(5));
}
