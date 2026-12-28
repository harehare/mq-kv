//! `FAILOVER` loses no write and leaves one primary.

mod common;

use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::time::{Duration, Instant};

use common::{Client, serve, start};
use mq_kv::address::Address;
use mq_kv::server::{Config, Store};

fn replica(primary: SocketAddr) -> SocketAddr {
    let addr = serve(move || {
        let mut store = Store::new(Config::default());
        store.follow(Address::new("127.0.0.1", primary.port()));
        store
    });
    linked(addr);
    addr
}

fn linked(addr: SocketAddr) {
    Client::new(addr).until("INFO replication", |v| v.contains("master_link_status:up"));
}

/// Waits until `addr` is a replica of `primary`.
fn follows(addr: SocketAddr, primary: SocketAddr) {
    let port = format!("master_port:{}", primary.port());
    Client::new(addr).until("INFO replication", |v| {
        v.contains(&port) && v.contains("master_link_status:up")
    });
}

fn state(client: &mut Client, wanted: &str) {
    let wanted = format!("master_failover_state:{wanted}");
    client.until("INFO replication", |v| v.contains(&wanted));
}

#[test]
fn no_write_that_was_answered_is_lost() {
    let old = start(Config::default);
    let (new, third) = (replica(old), replica(old));
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            std::thread::spawn(move || {
                let mut client = Client::new(old);

                for n in 0.. {
                    let reply = client.run(&format!("SET {writer}:{n} v"));

                    if reply != "+OK" {
                        assert!(reply.starts_with("-READONLY"), "{reply}");
                        assert!(reply.contains(&new.to_string()), "{reply}");
                        return n;
                    }
                }

                unreachable!()
            })
        })
        .collect();

    std::thread::sleep(Duration::from_millis(200));
    let mut admin = Client::new(old);
    let failover = format!("FAILOVER TO 127.0.0.1 {} TIMEOUT 9000", new.port());
    assert_eq!(admin.run(&failover), "+OK");
    let counts: Vec<i32> = writers.into_iter().map(|w| w.join().unwrap()).collect();

    follows(old, new);
    // One that was not chosen is sent on.
    follows(third, new);
    let mut client = Client::new(new);
    assert!(client.run("INFO replication").contains("role:master"));
    let total: i32 = counts.iter().sum();
    assert!(total > 0);
    assert_eq!(client.run("DBSIZE"), format!(":{total}"));

    for (writer, count) in counts.iter().enumerate() {
        assert_eq!(client.run(&format!("EXISTS {writer}:{}", count - 1)), ":1");
    }

    client.until("SET after v", |v| v == "+OK");
    assert_eq!(client.run("WAIT 2 5000"), ":2");
    assert_eq!(Client::new(old).run("GET after"), "v");
    // Neither had to be sent everything again.
    assert!(client.run("INFO stats").contains("sync_full:0"));
}

#[test]
fn it_can_go_back_and_forth() {
    let a = start(Config::default);
    let b = replica(a);

    for (from, to) in [(a, b), (b, a), (a, b)] {
        let mut client = Client::new(from);
        client.run("INCR n");
        client.until("FAILOVER", |v| v == "+OK");
        follows(from, to);
    }

    let mut client = Client::new(b);
    assert_eq!(client.run("GET n"), "3");
}

/// A replica played by the test, which listens on the address returned.
fn fake(primary: SocketAddr) -> (Client, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut replica = Client::new(primary);
    let port = listener.local_addr().unwrap().port();
    replica.write(
        format!(
            "*6\r\n$4\r\nSYNC\r\n$1\r\n0\r\n$0\r\n\r\n$0\r\n\r\n$0\r\n\r\n${}\r\n{port}\r\n",
            port.to_string().len()
        )
        .as_bytes(),
    );
    while replica.read() != "[SNAPSHOT-END]" {}
    (replica, listener)
}

#[test]
fn writes_go_on_if_no_replica_is_ready_in_time() {
    let addr = start(Config::default);
    let (_silent, _listener) = fake(addr);
    let (mut admin, mut writer) = (Client::new(addr), Client::new(addr));
    let begun = Instant::now();
    assert_eq!(admin.run("FAILOVER TIMEOUT 300"), "+OK");
    state(&mut admin, "waiting-for-sync");
    assert!(admin.run("FAILOVER").contains("already in progress"));
    assert!(admin.run("REPLICAOF NO ONE").contains("not allowed"));

    assert_eq!(writer.run("SET k v"), "+OK");
    assert!(begun.elapsed() >= Duration::from_millis(290));
    state(&mut admin, "no-failover");

    // The same when told to stop.
    assert_eq!(admin.run("FAILOVER"), "+OK");
    writer.send("SET k w");
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(admin.run("GET k"), "v");
    assert_eq!(admin.run("FAILOVER ABORT"), "+OK");
    assert_eq!(writer.read(), "+OK");
    assert!(admin.run("FAILOVER ABORT").contains("No failover"));
}

#[test]
fn a_replica_that_refuses_changes_nothing() {
    let addr = start(Config::default);
    let (mut link, listener) = fake(addr);
    let mut admin = Client::new(addr);
    assert_eq!(admin.run("FAILOVER"), "+OK");
    link.send("REPLCONF ACK 1000000");

    let (mut asked, _) = listener.accept().unwrap();
    asked.write_all(b"-ERR no\r\n").unwrap();
    assert_eq!(admin.run("SET k v"), "+OK");
    assert!(admin.run("INFO replication").contains("role:master"));
}

#[test]
fn one_that_may_have_taken_over_leaves_no_two_primaries() {
    let addr = start(Config::default);
    let (mut link, listener) = fake(addr);
    let mut admin = Client::new(addr);
    assert_eq!(admin.run("FAILOVER"), "+OK");
    link.send("REPLCONF ACK 1000000");

    // Asked, but gone without a word.
    drop(listener.accept().unwrap());
    let mut writer = Client::new(addr);
    assert!(writer.run("SET k v").starts_with("-READONLY"));
    state(&mut admin, "failover-in-progress");

    // Only someone who knows better makes it the primary again.
    assert_eq!(admin.run("FAILOVER ABORT"), "+OK");
    assert_eq!(writer.run("SET k v"), "+OK");

    // The other is not asked again, though that was about to be done.
    std::thread::sleep(Duration::from_millis(1300));
    listener.set_nonblocking(true).unwrap();
    assert!(listener.accept().is_err());
}

#[test]
fn what_failover_takes() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    assert!(client.run("FAILOVER").contains("requires connected"));
    let copy = replica(addr);
    assert!(Client::new(copy).run("FAILOVER").contains("not valid"));

    for (wrong, why) in [
        ("FAILOVER TIMEOUT 0", "greater than 0"),
        ("FAILOVER TO 127.0.0.1", "syntax"),
        ("FAILOVER TO 127.0.0.1 1", "not a replica"),
        ("FAILOVER FORCE", "requires both"),
        ("FAILOVER NOW", "syntax"),
    ] {
        let reply = client.run(wrong);
        assert!(reply.contains(why), "{wrong}: {reply}");
    }

    client.run("MULTI");
    assert!(client.run("FAILOVER").contains("not allowed"));
    client.run("DISCARD");
    assert_eq!(client.run("SET k v"), "+OK");
}
