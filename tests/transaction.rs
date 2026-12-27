mod common;

use common::{Client, serve, start, temp};
use mq_kv::aof::{Aof, Fsync};
use mq_kv::db::{Databases, DbIndex};
use mq_kv::server::{Config, Store};

#[test]
fn queued_commands_run_together() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    let mut other = Client::new(addr);
    assert_eq!(c.run("MULTI"), "+OK");
    assert_eq!(c.run("SET k 1"), "+QUEUED");
    assert_eq!(c.run("INCR k"), "+QUEUED");
    assert_eq!(c.run("LPUSH k x"), "+QUEUED");
    assert_eq!(other.run("GET k"), "$-1");
    // A failure while running does not undo the rest.
    let replies = c.run("EXEC");
    assert!(replies.starts_with("[+OK :2 -WRONGTYPE"), "{replies}");
    assert_eq!(other.run("GET k"), "2");

    c.run("MULTI");
    c.run("SET k 9");
    assert_eq!(c.run("DISCARD"), "+OK");
    assert_eq!(c.run("GET k"), "2");
    assert!(c.run("EXEC").starts_with("-ERR EXEC without MULTI"));
}

#[test]
fn a_command_that_cannot_be_queued_aborts_the_transaction() {
    let mut c = Client::new(start(Config::default));

    for bad in ["NOPE", "GET", "SUBSCRIBE c", "SYNC"] {
        c.run("MULTI");
        c.run("SET k 1");
        assert!(c.run(bad).starts_with("-ERR"), "{bad}");
        assert!(c.run("EXEC").starts_with("-EXECABORT"), "{bad}");
    }

    assert_eq!(c.run("EXISTS k"), ":0");

    for nested in ["MULTI", "WATCH k"] {
        c.run("MULTI");
        assert!(c.run(nested).starts_with("-ERR"), "{nested}");
        assert!(c.run("EXEC").starts_with("-EXECABORT"), "{nested}");
    }
}

#[test]
fn watch_aborts_when_a_key_changes() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    let mut other = Client::new(addr);
    let attempt = |c: &mut Client| {
        c.run("MULTI");
        c.run("SET result done");
        c.run("EXEC")
    };
    c.run("SET k 1");

    for change in ["SET k 2", "DEL k", "RPUSH k x", "FLUSHALL"] {
        assert_eq!(c.run("WATCH k"), "+OK");
        other.run(change);
        assert_eq!(attempt(&mut c), "*-1", "{change}");
    }

    // Reading, or writing another key, changes nothing.
    c.run("WATCH k");
    other.run("GET k");
    other.run("SET j 1");
    assert_eq!(attempt(&mut c), "[+OK]");

    // Watching ends with EXEC, and with UNWATCH.
    other.run("SET k 3");
    assert_eq!(attempt(&mut c), "[+OK]");
    c.run("WATCH k");
    other.run("SET k 4");
    c.run("UNWATCH");
    assert_eq!(attempt(&mut c), "[+OK]");

    // Expiring is a change.
    c.run("SET brief 1 PX 30");
    c.run("WATCH brief");
    std::thread::sleep(std::time::Duration::from_millis(60));
    assert_eq!(attempt(&mut c), "*-1");
}

#[test]
fn the_log_keeps_a_transaction_whole() {
    let dir = temp("tx");
    let path = dir.join("tx.aof");
    let target = path.clone();
    let addr = serve(move || {
        let mut store = Store::default();
        store.aof = Some(Aof::open(&target, Fsync::Always, &mut store.dbs).unwrap());
        store
    });
    let mut c = Client::new(addr);
    c.run("SET before 1");
    c.run("MULTI");
    c.run("SET a 1");
    c.run("SET b 2");
    c.run("EXEC");

    let data = std::fs::read(&path).unwrap();
    let load = |bytes: &[u8]| {
        let copy = dir.join("copy.aof");
        std::fs::write(&copy, bytes).unwrap();
        let mut dbs = Databases::default();
        Aof::open(&copy, Fsync::No, &mut dbs).unwrap();
        let db = &dbs[DbIndex::FIRST];
        ["before", "a", "b"].map(|k| db.value(k.as_bytes()).is_some())
    };
    assert!(String::from_utf8_lossy(&data).contains("MULTI"));
    assert_eq!(load(&data), [true, true, true]);
    // Cut anywhere inside the transaction, none of it is applied.
    let start = data.windows(5).position(|w| w == b"MULTI").unwrap();

    for cut in start..data.len() {
        assert_eq!(load(&data[..cut]), [true, false, false], "cut at {cut}");
    }

    std::fs::remove_dir_all(dir).unwrap();
}

/// A key that a command only reads is not changed by it.
#[test]
fn watch_does_not_mind_a_key_being_copied() {
    let addr = start(Config::default);
    let (mut watcher, mut writer) = (Client::new(addr), Client::new(addr));

    for command in [
        "COPY s d REPLACE",
        "SUNIONSTORE d s",
        "SINTERSTORE d s s",
        "SDIFFSTORE d s none",
        "ZUNIONSTORE d 1 s",
        "ZRANGESTORE d z 0 -1",
        "BITOP NOT d t",
        "PFMERGE d p",
        "GEOSEARCHSTORE d g FROMLONLAT 0 0 BYRADIUS 9 km",
        "GEORADIUS g 0 0 9 km STORE d",
        "SORT s ALPHA STORE d",
    ] {
        writer.run("FLUSHALL");
        writer.run("SADD s a");
        writer.run("ZADD z 1 a");
        writer.run("SET t v");
        writer.run("PFADD p a");
        writer.run("GEOADD g 0 0 a");

        for (watched, reply) in [("s z t p g", "[+PONG]"), ("d", "*-1")] {
            watcher.run(&format!("WATCH {watched}"));
            assert!(!writer.run(command).starts_with('-'), "{command}");
            watcher.run("MULTI");
            watcher.run("PING");
            assert_eq!(watcher.run("EXEC"), reply, "{command}, {watched}");
        }
    }
}

#[test]
fn exec_runs_only_if_its_conditions_hold() {
    let addr = start(Config::default);
    let (mut client, mut other) = (Client::new(addr), Client::new(addr));
    client.run("SET a 1");
    client.run("SET b secret");
    client.run("RPUSH l x");

    for (condition, runs) in [
        ("XX a", true),
        ("NX a", false),
        ("NX none", true),
        ("IFEQ a 1", true),
        ("IFEQ a 2", false),
        ("IFEQ none 1", false),
        ("IFNE none 1", true),
        ("IFNE a 1", false),
        ("XX a IFEQ a 1 NX none", true),
        ("XX a IFEQ a 2 NX none", false),
    ] {
        client.run("MULTI");
        client.run("INCR runs");
        let reply = client.run(&format!("EXEC {condition}"));
        assert_eq!(reply != "*-1", runs, "{condition}: {reply}");
    }

    assert_eq!(client.run("GET runs"), "5");

    // What is not a condition, or cannot be asked, ends the transaction too.
    for condition in ["FOO", "IFEQ a", "XX a b", "XX", "IFEQ l 1"] {
        client.run("MULTI");
        client.run("INCR runs");
        let reply = client.run(&format!("EXEC {condition}"));
        assert!(reply.starts_with("-EXECABORT"), "{condition}: {reply}");
        assert!(client.run("DISCARD").starts_with("-ERR"));
    }

    // Nothing is told of keys that the user may not read.
    client.run("ACL SETUSER some on >pw ~a* +@all");
    other.run("AUTH some pw");

    for condition in ["IFEQ b secret", "IFEQ b wrong", "XX a NX none"] {
        other.run("MULTI");
        let reply = other.run(&format!("EXEC {condition}"));
        assert!(reply.contains("NOPERM"), "{condition}: {reply}");
    }

    assert!(client.run("ACL LOG").contains("object b username some"));
    assert_eq!(client.run("GET runs"), "5");
}
