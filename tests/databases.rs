//! The numbered databases.

use mq_kv::aof::{Aof, Fsync};
use mq_kv::db::{Databases, DbIndex, Value};
use mq_kv::server::{Config, Store};

mod common;

use common::{Client, serve, start, temp};

fn db(n: i64) -> DbIndex {
    DbIndex::new(n).unwrap()
}

#[test]
fn each_database_has_its_own_keys() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    c.run("SET k zero");
    assert_eq!(c.run("SELECT 3"), "+OK");
    assert_eq!(c.run("GET k"), "$-1");
    c.run("SET k three");
    c.run("SET only 1");
    assert_eq!(c.run("DBSIZE"), ":2");
    assert!(c.run("INFO keyspace").contains("db0:keys=1"));
    assert!(c.run("INFO keyspace").contains("db3:keys=2"));
    assert!(c.run("CLIENT INFO").contains(" db=3 "));
    assert_eq!(c.run("CONFIG GET databases"), "[databases 16]");
    assert!(c.run("CONFIG SET databases 4").starts_with("-ERR"));
    assert!(c.run("SELECT 16").starts_with("-ERR"));
    assert!(c.run("SELECT -1").starts_with("-ERR"));

    // Another connection starts in database 0.
    let mut other = Client::new(addr);
    assert_eq!(other.run("GET k"), "zero");

    c.run("FLUSHDB");
    assert_eq!(c.run("DBSIZE"), ":0");
    assert_eq!(other.run("GET k"), "zero");

    c.run("SET k three");
    assert_eq!(c.run("RESET"), "+RESET");
    assert_eq!(c.run("GET k"), "zero");
    c.run("FLUSHALL");
    c.run("SELECT 3");
    assert_eq!(c.run("DBSIZE"), ":0");
}

#[test]
fn keys_move_and_databases_trade_places() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    c.run("SET k v EX 100");
    assert_eq!(c.run("MOVE k 1"), ":1");
    assert_eq!(c.run("GET k"), "$-1");
    assert_eq!(c.run("MOVE k 1"), ":0");
    assert!(c.run("MOVE k 0").starts_with("-ERR source and destination"));
    c.run("SELECT 1");
    assert_eq!(c.run("GET k"), "v");
    assert_eq!(c.run("TTL k"), ":100");

    assert_eq!(c.run("COPY k k DB 2"), ":1");
    assert_eq!(c.run("COPY k k DB 2"), ":0");
    assert_eq!(c.run("COPY k k DB 2 REPLACE"), ":1");
    assert!(
        c.run("COPY k k DB 1")
            .starts_with("-ERR source and destination")
    );
    assert!(c.run("COPY k k DB 99").starts_with("-ERR DB index"));

    assert_eq!(c.run("SWAPDB 0 1"), "+OK");
    assert_eq!(c.run("GET k"), "$-1");
    c.run("SELECT 0");
    assert_eq!(c.run("GET k"), "v");
    assert!(c.run("SWAPDB 0 x").starts_with("-ERR invalid second"));
}

#[test]
fn watching_and_waiting_are_by_database() {
    let addr = start(Config::default);
    let mut watcher = Client::new(addr);
    let mut c = Client::new(addr);

    // A write to the same name elsewhere is not a change.
    watcher.run("WATCH k");
    c.run("SELECT 1");
    c.run("SET k v");
    watcher.run("MULTI");
    watcher.run("PING");
    assert_eq!(watcher.run("EXEC"), "[+PONG]");

    // A key moved in is one, and so is a database traded.
    watcher.run("WATCH k");
    assert_eq!(c.run("MOVE k 0"), ":1");
    watcher.run("MULTI");
    watcher.run("PING");
    assert_eq!(watcher.run("EXEC"), "*-1");

    watcher.run("WATCH k");
    c.run("SWAPDB 0 2");
    watcher.run("MULTI");
    watcher.run("PING");
    assert_eq!(watcher.run("EXEC"), "*-1");

    // A waiter is woken only by its own database.
    let mut waiter = Client::new(addr);
    waiter.run("SELECT 5");
    waiter.send("BLPOP q 0");
    wait_until(|| c.run("INFO clients").contains("blocked_clients:1"));
    c.run("RPUSH q elsewhere");
    assert!(c.run("INFO clients").contains("blocked_clients:1"));
    c.run("SELECT 5");
    c.run("RPUSH q here");
    assert_eq!(waiter.read(), "[q here]");

    // Or by a list that arrives with another database.
    waiter.send("BLPOP q 0");
    wait_until(|| c.run("INFO clients").contains("blocked_clients:1"));
    c.run("SELECT 6");
    c.run("RPUSH q traded");
    c.run("SWAPDB 5 6");
    assert_eq!(waiter.read(), "[q traded]");
}

#[test]
fn a_transaction_may_change_database() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);

    for line in ["MULTI", "SET a 0", "SELECT 2", "SET a 2", "EXEC"] {
        c.run(line);
    }

    assert_eq!(c.run("GET a"), "2");
    c.run("SELECT 0");
    assert_eq!(c.run("GET a"), "0");
}

#[test]
fn events_name_the_database() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    c.run("CONFIG SET notify-keyspace-events KEA");
    let mut listener = Client::new(addr);
    listener.run("PSUBSCRIBE __key*__:*");
    c.run("SELECT 4");
    c.run("SET k v");
    let event = listener.read();
    assert!(event.contains("__keyspace@4__:k"), "{event}");
    let event = listener.read();
    assert!(event.contains("__keyevent@4__:set"), "{event}");
}

#[test]
fn the_log_keeps_each_key_in_its_database() {
    let dir = temp("databases");
    let path = dir.join("data.aof");
    let served = path.clone();
    let addr = serve(move || {
        let mut store = Store::new(Config::default());
        store.aof = Some(Aof::open(&served, Fsync::Always, &mut store.dbs).unwrap());
        store
    });
    let mut c = Client::new(addr);

    for line in [
        "SET zero 0",
        "SELECT 1",
        "SET moved 1",
        "SET stays 1",
        "MOVE moved 2",
        "COPY stays copied DB 3",
        "SELECT 7",
        "MULTI",
        "SET seven 7",
        "SET also 7",
        "EXEC",
        "SWAPDB 7 8",
    ] {
        c.run(line);
    }

    let load = || {
        let copy = dir.join("copy.aof");
        std::fs::copy(&path, &copy).unwrap();
        let mut dbs = Databases::default();
        Aof::open(&copy, Fsync::No, &mut dbs).unwrap();
        dbs
    };
    let has = |dbs: &Databases, n, key: &str| dbs[db(n)].value(key.as_bytes()).is_some();
    let check = |dbs: &Databases| {
        assert!(has(dbs, 0, "zero") && !has(dbs, 0, "stays"));
        assert!(has(dbs, 1, "stays") && !has(dbs, 1, "moved"));
        assert!(has(dbs, 2, "moved"));
        assert!(has(dbs, 3, "copied"));
        assert!(has(dbs, 8, "seven") && has(dbs, 8, "also") && !has(dbs, 7, "seven"));
    };
    check(&load());

    // And what is written afresh from the data says the same.
    assert!(c.run("BGREWRITEAOF").starts_with('+'));
    wait_until(|| {
        c.run("INFO persistence")
            .contains("aof_rewrite_in_progress:0")
    });
    let dbs = load();
    check(&dbs);
    assert!(matches!(dbs[db(1)].value(b"stays"), Some(Value::Str(v)) if **v == *b"1"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_holds_the_same_databases() {
    let primary = start(Config::default);
    let mut p = Client::new(primary);
    // Some of it before the replica comes, to be copied.
    p.run("SELECT 9");

    for i in 0..500 {
        p.run(&format!("SET before:{i} {i}"));
    }

    let replica = start(Config::default);
    let mut r = Client::new(replica);
    r.run(&format!("REPLICAOF {} {}", primary.ip(), primary.port()));
    wait_until(|| r.run("INFO replication").contains("master_link_status:up"));
    r.run("SELECT 9");
    assert_eq!(r.run("DBSIZE"), ":500");

    // And some after, sent as it happens.
    p.run("SET after 9");
    p.run("MOVE after 10");
    p.run("SWAPDB 9 11");
    r.run("SELECT 11");
    wait_until(|| r.run("DBSIZE") == ":500");
    r.run("SELECT 10");
    wait_until(|| r.run("GET after") == "9");
    r.run("SELECT 9");
    assert_eq!(r.run("DBSIZE"), ":0");
}

fn wait_until(mut done: impl FnMut() -> bool) {
    let started = std::time::Instant::now();

    while !done() {
        assert!(started.elapsed().as_secs() < 10, "timed out");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn a_log_from_before_keeps_the_spellings_it_accepted() {
    let dir = temp("spellings");
    let path = dir.join("old.aof");
    // Earlier versions took these for numbers, and logged them as sent.
    let log: String = [
        "SET k hello",
        "SETRANGE k 007 !",
        "INCRBY n +7",
        "RPUSH l a a",
        "LREM l -0 a",
    ]
    .iter()
    .map(|line| {
        let words: Vec<&str> = line.split(' ').collect();
        let bulk = |w: &&str| format!("${}\r\n{w}\r\n", w.len());
        format!(
            "*{}\r\n{}",
            words.len(),
            words.iter().map(bulk).collect::<String>()
        )
    })
    .collect();
    std::fs::write(&path, log).unwrap();

    let mut dbs = Databases::default();
    Aof::open(&path, Fsync::No, &mut dbs).unwrap();
    let db = &dbs[DbIndex::FIRST];
    assert!(matches!(db.value(b"k"), Some(Value::Str(v)) if **v == *b"hello\0\0!"));
    assert!(matches!(db.value(b"n"), Some(Value::Str(v)) if **v == *b"7"));
    assert!(db.value(b"l").is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn many_keys_that_expire_at_once_do_not_linger() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    c.run("SELECT 2");

    for i in 0..300 {
        let keys: Vec<String> = (0..100).map(|j| format!("k:{i}:{j} v")).collect();
        c.run(&format!("MSETEX 100 {} PX 1500", keys.join(" ")));
        c.run(&format!("HSET h:{i} f v g v"));
        c.run(&format!("HPEXPIRE h:{i} 1500 FIELDS 2 f g"));
    }

    // Nothing reads them, so only the server's own rounds remove them. A round
    // each 100 ms alone would take far longer than this waits.
    c.until("DBSIZE", |n| n == ":0");
}
