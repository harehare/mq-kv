mod common;

use std::io::Write;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use common::{Client, serve, start};
use mq_kv::address::Address;
use mq_kv::server::{Config, Store};

/// A primary holding replies until `replicas` have the writes.
fn primary(replicas: usize, timeout: u64) -> SocketAddr {
    start(move || Config {
        sync_replicas: replicas,
        sync_timeout: (timeout > 0).then(|| Duration::from_millis(timeout)),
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

/// Acknowledges everything that will ever be sent.
fn confirm(replica: &mut Client) {
    replica.send("REPLCONF ACK 1000000000");
}

/// Waits until the server has counted the replica.
fn answering(admin: &mut Client) {
    admin.until("INFO replication", |v| v.contains("connected_slaves:1"));
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn no_one_hears_of_a_write_until_a_replica_has_it() {
    let addr = primary(1, 0);
    let mut admin = Client::new(addr);
    let mut replica = fake_replica(addr);
    answering(&mut admin);

    let (mut writer, mut reader) = (Client::new(addr), Client::new(addr));
    // Pipelined: all run at once, and are answered in order.
    writer.send("SET k v");
    writer.send("PING");
    admin.until("CLIENT LIST", |v| v.contains("cmd=ping"));
    // Another key can be read, the written one cannot.
    assert_eq!(reader.run("GET other"), "$-1");
    reader.send("GET k");

    let started = Instant::now();
    std::thread::sleep(Duration::from_millis(200));
    confirm(&mut replica);
    assert_eq!(writer.read(), "+OK");
    assert_eq!(writer.read(), "+PONG");
    assert_eq!(reader.read(), "v");
    assert!(started.elapsed() >= Duration::from_millis(200));
}

#[test]
fn a_reply_held_too_long_closes_the_client() {
    let addr = primary(1, 200);
    let mut admin = Client::new(addr);
    let _replica = fake_replica(addr);
    answering(&mut admin);

    let mut writer = Client::new(addr);
    writer.send("SET k v");
    assert!(writer.closed());
    // The write was made, but no one may read it.
    let mut reader = Client::new(addr);
    reader.send("GET k");
    assert!(reader.closed());
}

#[test]
fn writes_need_enough_replicas() {
    let addr = start(|| Config {
        min_replicas: 1,
        ..Config::default()
    });
    let mut c = Client::new(addr);
    assert!(c.run("SET k v").starts_with("-NOREPLICAS"));
    assert_eq!(c.run("GET k"), "$-1");

    let replica = fake_replica(addr);
    answering(&mut c);
    assert_eq!(c.run("SET k v"), "+OK");
    drop(replica);
    c.until("SET k w", |v| v.starts_with("-NOREPLICAS"));
}

#[test]
fn a_real_replica_confirms() {
    let addr = primary(1, 0);
    let replica = serve(move || {
        let mut store = Store::new(Config::default());
        store.follow(Address::new("127.0.0.1", addr.port()));
        store
    });
    let (mut p, mut r) = (Client::new(addr), Client::new(replica));
    // Refused until the replica is there to confirm it.
    p.until("SET k v", |v| v == "+OK");
    assert_eq!(r.run("GET k"), "v");

    p.run("MULTI");
    p.run("INCR n");
    p.run("RPUSH list a");
    assert_eq!(p.run("EXEC"), "[:1 :1]");
    assert_eq!(r.run("GET n"), "1");

    let mut waiter = Client::new(addr);
    waiter.send("BLPOP queue 0");
    p.run("RPUSH queue job");
    assert_eq!(waiter.read(), "[queue job]");
    assert_eq!(r.run("LLEN queue"), ":0");
}

#[test]
fn replicas_number_the_stream_as_their_primary_does() {
    let addr = start(Config::default);
    let follow = move || {
        serve(move || {
            let mut store = Store::new(Config::default());
            store.follow(Address::new("127.0.0.1", addr.port()));
            store
        })
    };
    let offset = |c: &mut Client, field: &str| {
        let info = c.run("INFO replication");
        let line = info.lines().find_map(|l| l.strip_prefix(field));
        line.unwrap_or("-").to_string()
    };
    let mut p = Client::new(addr);
    let mut early = Client::new(follow());
    early.until("INFO replication", |v| v.contains("status:up"));
    p.run("SET k v");
    // Joins after the other has been counting for a while.
    let mut late = Client::new(follow());
    late.until("GET k", |v| v == "v");

    for replica in [&mut early, &mut late] {
        let started = Instant::now();

        // A `PING` may be on its way, so look until they agree.
        while offset(replica, "slave_repl_offset:") != offset(&mut p, "master_repl_offset:") {
            assert!(started.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

#[test]
fn a_late_answer_does_not_keep_a_group_together() {
    let addr = start(|| Config {
        group_size: NonZeroUsize::new(2),
        ..Config::default()
    });
    let mut c = Client::new(addr);
    let mut replica = fake_replica(addr);
    let mut answer = |offset: u64| {
        replica.send(&format!("REPLCONF ACK {offset}"));
        std::thread::sleep(Duration::from_millis(50));
    };
    // The length of one `PING`.
    std::thread::sleep(Duration::from_millis(250));
    answer(14);
    assert_eq!(c.run("GET k"), "$-1");

    // It arrives now, but answers a `PING` of more than a second ago.
    std::thread::sleep(Duration::from_millis(1300));
    answer(14);
    assert!(c.run("GET k").starts_with("-NOQUORUM"));

    answer(1_000_000_000);
    assert_eq!(c.run("GET k"), "$-1");
}

/// What a primary sends is taken in by code that expects every command to have a
/// name, so a link that brings one without is given up.
#[test]
fn an_empty_command_from_the_primary_does_no_harm() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let replica = serve(move || {
        let mut store = Store::new(Config::default());
        store.follow(Address::new("127.0.0.1", port));
        store
    });

    let end = "*1\r\n$12\r\nSNAPSHOT-END\r\n";
    let multi = "*1\r\n$5\r\nMULTI\r\n";
    let unnamed = "*2\r\n$4\r\nINDB\r\n$1\r\n1\r\n";
    let set = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let mut client = Client::new(replica);
    listener.set_nonblocking(true).unwrap();
    // Not without end: a replica that is gone does not connect.
    let accept = || {
        let begun = Instant::now();

        loop {
            if let Ok((link, _)) = listener.accept() {
                link.set_nonblocking(false).unwrap();
                return link;
            }

            assert!(begun.elapsed() < Duration::from_secs(10), "no link");
            std::thread::sleep(Duration::from_millis(10));
        }
    };

    for before in ["", end, &[end, multi].concat()] {
        for empty in ["*0\r\n", "*-1\r\n"] {
            let mut link = accept();
            link.write_all([before, empty].concat().as_bytes()).unwrap();
            assert_eq!(client.run("PING"), "+PONG");
        }
    }

    // The replica goes on with a link that is as it should be.
    let mut link = accept();
    link.write_all([end, unnamed, set].concat().as_bytes())
        .unwrap();
    client.until("GET k", |v| v == "v");
}
