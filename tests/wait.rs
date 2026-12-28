mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{Client, serve, start, temp};
use mq_kv::address::Address;
use mq_kv::aof::{Aof, Fsync};
use mq_kv::server::{Config, Store};

/// A store that logs to `path`, following `primary` if given.
fn store(path: &Path, policy: Fsync, primary: Option<u16>) -> Store {
    let mut store = Store::new(Config::default());
    store.aof = Some(Aof::open(path, policy, &mut store.dbs).unwrap());

    if let Some(port) = primary {
        store.follow(Address::new("127.0.0.1", port));
    }

    store
}

#[test]
fn writes_reach_replicas_and_disks() {
    let dir = temp("wait");
    let path = dir.join("primary.aof");
    let primary = serve(move || store(&path, Fsync::EverySec, None));
    let mut p = Client::new(primary);
    // Nothing written, so nothing to wait for.
    assert_eq!(p.run("WAIT 0 0"), ":0");
    p.run("SET before 1");
    assert_eq!(p.run("WAIT 1 50"), ":0");

    let path = dir.join("replica.aof");
    let replica = serve(move || store(&path, Fsync::EverySec, Some(primary.port())));
    let mut r = Client::new(replica);
    r.until("GET before", |v| v == "1");

    p.run("SET k v");
    assert_eq!(p.run("WAIT 1 0"), ":1");
    // Already there, so no asking is needed.
    assert_eq!(r.run("GET k"), "v");
    assert_eq!(p.run("WAITAOF 1 1 0"), "[:1 :1]");

    // More replicas than there are: the timeout says how many there were.
    let started = Instant::now();
    assert_eq!(p.run("WAIT 2 100"), ":1");
    assert!(started.elapsed() >= Duration::from_millis(100));

    // What is sent meanwhile runs after the wait, and `WAIT` in a transaction
    // does not wait.
    p.run("SET k w");
    p.send("WAIT 1 0");
    p.send("PING");
    assert_eq!(p.read(), ":1");
    assert_eq!(p.read(), "+PONG");
    p.run("MULTI");
    p.run("WAIT 9 0");
    assert_eq!(p.run("EXEC"), "[:1]");

    assert!(r.run("WAIT 0 0").starts_with("-ERR WAIT cannot"));
    assert!(p.run("INFO replication").contains("master_repl_offset:"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_aof_that_is_never_synced_times_out() {
    let dir = temp("waitaof");
    let path = dir.join("a.aof");
    let addr = serve(move || store(&path, Fsync::No, None));
    let mut c = Client::new(addr);
    c.run("SET k v");
    assert_eq!(c.run("WAITAOF 1 0 50"), "[:0 :0]");
    assert_eq!(c.run("CONFIG SET appendfsync always"), "+OK");
    c.run("SET k w");
    assert_eq!(c.run("WAITAOF 1 0 0"), "[:1 :0]");

    let mut plain = Client::new(start(Config::default));
    assert!(
        plain
            .run("WAITAOF 1 0 0")
            .starts_with("-ERR WAITAOF cannot")
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn becoming_a_replica_ends_the_wait() {
    let addr = start(Config::default);
    let (mut waiter, mut admin) = (Client::new(addr), Client::new(addr));
    waiter.send("WAIT 1 0");
    // Waits until the server has the wait, which `CLIENT LIST` shows.
    admin.until("CLIENT LIST", |v| v.contains("cmd=wait"));
    assert_eq!(admin.run("REPLICAOF 127.0.0.1 1"), "+OK");
    assert!(waiter.read().starts_with("-UNBLOCKED"));
}

#[test]
fn a_write_after_a_quiet_time_is_synced_at_once() {
    let path = temp("quiet").join("a.aof");
    let mut c = Client::new(serve(move || store(&path, Fsync::EverySec, None)));
    let mut quick = 0;

    for _ in 0..4 {
        // The last sync has to be more than a second ago.
        std::thread::sleep(Duration::from_millis(1200));
        c.run("SET k v");
        let started = Instant::now();
        assert_eq!(c.run("WAITAOF 1 0 0"), "[:1 :0]");
        quick += usize::from(started.elapsed() < Duration::from_millis(200));
    }

    // Not all: a disk can be busy.
    assert!(quick >= 3, "{quick} of 4");
}
