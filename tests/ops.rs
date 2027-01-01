mod common;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use common::{Client, serve, start, temp};

use mq_kv::acl::Acl;
use mq_kv::address::Address;
use mq_kv::aof::{Aof, Fsync};
use mq_kv::command::table;
use mq_kv::db::{Databases, DbIndex};
use mq_kv::server::{Config, Store};

#[test]
fn every_command_in_the_table_exists() {
    let admin = [
        "ACL",
        "CONFIG",
        "INFO",
        "SLOWLOG",
        "SAVE",
        "BGSAVE",
        "LASTSAVE",
        "BGREWRITEAOF",
        "REPLICAOF",
        "SLAVEOF",
        // It would stop the server.
        "SHUTDOWN",
        // Its replies would be mixed with what it is shown.
        "MONITOR",
        "SYNC",
        "CLIENT",
        "AUTH",
        "QUIT",
    ];
    let mut c = Client::new(start(Config::default));

    for spec in table::COMMANDS {
        if !admin.contains(&spec.name) {
            let reply = c.run(spec.name);
            assert!(!reply.contains("unknown command"), "{}: {reply}", spec.name);
        }
    }

    assert!(c.run("NOPE").contains("unknown command"));
}

#[test]
fn connection_limit_and_idle_timeout() {
    let addr = start(|| Config {
        max_clients: 1,
        idle_timeout: Some(Duration::from_secs(1)),
        ..Config::default()
    });
    let mut first = Client::new(addr);
    assert_eq!(first.run("PING"), "+PONG");
    assert_eq!(
        Client::new(addr).read(),
        "-ERR max number of clients reached"
    );
    assert!(first.closed());
    assert_eq!(Client::new(addr).run("PING"), "+PONG");
}

#[test]
fn settings_stats_and_clients() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    assert_eq!(c.run("CONFIG GET maxclients"), "[maxclients 10000]");
    assert_eq!(c.run("CONFIG SET maxclients 5 timeout 9"), "+OK");
    // Nothing is applied if any part is wrong.
    assert!(
        c.run("CONFIG SET timeout 3 maxclients 0")
            .starts_with("-ERR")
    );
    assert_eq!(c.run("CONFIG GET timeout"), "[timeout 9]");
    assert!(c.run("CONFIG SET dir /tmp").starts_with("-ERR"));

    assert_eq!(c.run("CONFIG SET slowlog-log-slower-than 0"), "+OK");
    assert_eq!(c.run("SLOWLOG RESET"), "+OK");
    c.run("CONFIG SET requirepass hunter2");
    let slow = c.run("SLOWLOG GET -1");
    assert!(
        slow.contains("(redacted)") && !slow.contains("hunter2"),
        "{slow}"
    );

    c.run("SET k v PX 1");
    c.until("EXISTS k", |r| r == ":0");
    let info = c.run("INFO");

    for line in ["connected_clients:1", "expired_keys:1", "role:master"] {
        assert!(info.contains(line), "{info}");
    }

    assert!(c.run("INFO commandstats").contains("cmdstat_set:calls=1,"));
    // Without the slow log, commands are counted but not timed.
    c.run("CONFIG SET slowlog-log-slower-than -1");
    c.run("SET k v");
    let stats = c.run("INFO commandstats");
    assert!(stats.contains("cmdstat_set:calls=2,"), "{stats}");

    assert_eq!(c.run("CLIENT SETINFO lib-name x"), "+OK");
    assert_eq!(c.run("CLIENT SETNAME me"), "+OK");
    assert_eq!(c.run("CLIENT GETNAME"), "me");
    let mut other = Client::new(addr);
    other.run("AUTH hunter2");
    let id = other.run("CLIENT ID");
    assert!(c.run("CLIENT LIST").contains("name=me"));
    assert_eq!(c.run(&format!("CLIENT KILL ID {}", &id[1..])), ":1");
    assert!(other.closed());
}

#[test]
fn users_are_limited_to_their_commands_and_keys() {
    let addr = start(|| Config {
        password: Some("root".into()),
        ..Config::default()
    });
    let mut admin = Client::new(addr);
    admin.run("AUTH root");
    assert_eq!(
        admin.run("ACL SETUSER bot on >pw ~bot:* +@read +set -keys"),
        "+OK"
    );
    assert!(admin.run("ACL SETUSER bot +nope").starts_with("-ERR"));

    let mut bot = Client::new(addr);
    assert_eq!(bot.run("AUTH bot pw"), "+OK");
    assert_eq!(bot.run("ACL WHOAMI"), "bot");
    assert_eq!(bot.run("SET bot:a 1"), "+OK");
    assert_eq!(bot.run("MGET bot:a bot:b"), "[1 $-1]");

    for denied in [
        "SET other 1",
        "MGET bot:a other",
        "RENAME bot:a other",
        "DEL bot:a",
        "KEYS *",
        "FLUSHALL",
        "CONFIG GET maxmemory",
        "ACL LIST",
        "CLIENT LIST",
        "SYNC",
    ] {
        assert!(bot.run(denied).starts_with("-NOPERM"), "{denied}");
    }
    // Changes apply to connections already open.
    admin.run("ACL SETUSER bot off");
    assert!(bot.run("GET bot:a").starts_with("-NOAUTH"));
    assert_eq!(admin.run("ACL DELUSER bot"), ":1");
    assert!(bot.closed());
}

#[test]
fn the_acl_file_round_trips() {
    let mut acl = Acl::default();
    let rules = ["on", ">pw", "~a:*", "~b:*", "+@all", "-@dangerous", "+keys"];
    acl.set_user("u", &rules.map(String::from)).unwrap();
    let text = acl.to_file();
    assert!(!text.contains("pw"), "{text}");
    let loaded = Acl::from_file(&text).unwrap();
    assert_eq!(loaded.user("u"), acl.user("u"));
    assert_eq!(loaded.user("default"), acl.user("default"));
    assert!(loaded.authenticate("u", b"pw") && !loaded.authenticate("u", b"other"));
}

#[test]
fn a_backup_that_is_cancelled_leaves_nothing() {
    let dir = temp("cancelled");
    let target = dir.clone();
    let mut c = Client::new(common::serve(|| {
        let mut store = Store::new(Config::default());
        store.backups.dir = Some(target);
        store
    }));
    let files = || std::fs::read_dir(&dir).unwrap().count();

    for i in 0..1000 {
        c.run(&format!("SET k{i} v"));
    }

    assert_eq!(c.run("BGSAVE SCHEDULE x"), "-ERR syntax error");
    assert!(
        c.run("BGSAVE CANCEL")
            .starts_with("-ERR Background saving is")
    );
    assert_eq!(files(), 0);

    // All at once, so that the first is still being written.
    let command = |words: &[&str]| {
        let args: Vec<Vec<u8>> = words.iter().map(|w| w.as_bytes().to_vec()).collect();
        let mut out = Vec::new();
        mq_kv::resp::encode_command(&args, &mut out);
        out
    };
    let (save, cancel) = (command(&["BGSAVE"]), command(&["BGSAVE", "CANCEL"]));
    c.write(&[save.clone(), cancel, save].concat());
    assert_eq!(c.read(), "+Background saving started");
    assert_eq!(c.read(), "+Background saving cancelled");
    assert_eq!(c.read(), "+Background saving started");

    // Only the second one is there in the end.
    let deadline = Instant::now() + Duration::from_secs(10);
    let done = |c: &mut Client| {
        let info = c.run("INFO persistence");
        info.contains("rdb_bgsave_in_progress:0") && info.contains("rdb_last_bgsave_status:ok")
    };

    while !done(&mut c) || files() != 1 {
        assert!(Instant::now() < deadline, "{}", files());
        std::thread::sleep(Duration::from_millis(10));
    }

    let file = std::fs::read_dir(&dir).unwrap().next().unwrap().unwrap();
    assert!(file.path().extension().is_some_and(|e| e == "aof"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn what_a_killed_backup_left_is_removed() {
    let dir = temp("left-behind");
    let [stale, held, other] =
        ["backup-1.aof.tmp", "backup-2.aof.tmp", "notes.aof.tmp"].map(|name| dir.join(name));
    let mut store = Store::new(Config::default());
    store.backups.dir = Some(dir.clone());

    for path in [&stale, &held, &other] {
        std::fs::write(path, "half").unwrap();
    }

    // As another server does that is writing it.
    let writing = std::fs::File::open(&held).unwrap();
    writing.lock().unwrap();
    let mut c = Client::new(common::serve(|| store));
    assert_eq!(c.run("SAVE"), "+OK");
    assert!(!stale.exists() && held.exists() && other.exists());

    // Once that one is gone, too, the next backup removes its file.
    drop(writing);
    assert_eq!(c.run("BGSAVE"), "+Background saving started");
    let deadline = Instant::now() + Duration::from_secs(10);

    while held.exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }

    assert!(other.exists());
    // It goes on writing after that file is gone.
    c.until("INFO persistence", |i| {
        i.contains("rdb_bgsave_in_progress:0")
    });
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn backups_restore_and_are_pruned() {
    let dir = temp("backup");
    let target = dir.clone();
    let addr = serve(move || {
        let mut store = Store::default();
        store.backups.dir = Some(target);
        store.backups.keep = 2;
        store
    });
    std::fs::write(dir.join("keep.txt"), "not a backup").unwrap();
    let mut c = Client::new(addr);

    for value in ["1", "2", "3"] {
        c.run(&format!("SET k {value}"));
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(c.run("SAVE"), "+OK");
    }

    assert_ne!(c.run("LASTSAVE"), ":0");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    assert_eq!(files.len(), 3, "{files:?}");

    let mut dbs = Databases::default();
    Aof::open(&files[0], Fsync::No, &mut dbs).unwrap();
    let db = &dbs[DbIndex::FIRST];
    assert!(matches!(db.value(b"k"), Some(mq_kv::db::Value::Str(v)) if **v == *b"2"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_copies_follows_and_takes_over() {
    let dir = temp("replica");
    let primary = start(|| Config {
        password: Some("pw".into()),
        ..Config::default()
    });
    let mut p = Client::new(primary);
    p.run("AUTH pw");
    p.run("SET before 1");
    p.run("MEM.ADD mem note");

    let path = dir.join("replica.aof");
    let aof = path.clone();
    let replica = serve(move || {
        let mut config = Config::default();
        config.primary.password = Some("pw".into());
        let mut store = Store::new(config);
        store.aof = Some(Aof::open(&aof, Fsync::Always, &mut store.dbs).unwrap());
        store.follow(Address::new("127.0.0.1", primary.port()));
        store
    });
    let mut r = Client::new(replica);
    r.until("GET before", |v| v == "1");
    p.run("SET after 2");
    p.run("RPUSH list a b");
    r.until("LRANGE list 0 -1", |v| v == "[a b]");
    assert_eq!(r.run("MEM.LEN mem"), ":1");
    assert!(r.run("SET x 1").starts_with("-READONLY"));
    assert!(r.run("INFO replication").contains("master_link_status:up"));
    assert!(p.run("INFO replication").contains("connected_slaves:1"));
    p.run("SET short 1 PX 50");
    r.until("EXISTS short", |v| v == ":0");
    p.run("DEL before");
    r.until("EXISTS before", |v| v == ":0");

    assert_eq!(r.run("REPLICAOF NO ONE"), "+OK");
    assert_eq!(r.run("SET x 1"), "+OK");
    p.until("INFO replication", |v| v.contains("connected_slaves:0"));

    // The replica's own log holds what it copied.
    let mut dbs = Databases::default();
    let copy = dir.join("copy.aof");
    std::fs::copy(&path, &copy).unwrap();
    Aof::open(&copy, Fsync::No, &mut dbs).unwrap();
    let db = &dbs[DbIndex::FIRST];

    for key in ["after", "list", "mem", "x"] {
        assert!(db.value(key.as_bytes()).is_some(), "{key}");
    }

    assert!(db.value(b"before").is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_reconnects_and_resyncs() {
    let primary = start(Config::default);
    let mut p = Client::new(primary);
    p.run("SET k 1");
    let replica = start(Config::default);
    let mut r = Client::new(replica);
    r.run("SET stale 1");
    r.run(&format!("REPLICAOF 127.0.0.1 {}", primary.port()));
    r.until("GET k", |v| v == "1");
    assert_eq!(r.run("EXISTS stale"), ":0");
    let list = p.run("CLIENT LIST");
    let line = list.lines().find(|l| l.contains("flags=S")).unwrap();
    let id = line.split_whitespace().next().unwrap().replace("id=", "");
    assert_eq!(p.run(&format!("CLIENT KILL ID {id}")), ":1");
    p.run("SET k 2");
    r.until("GET k", |v| v == "2");
}

#[test]
fn shutdown_closes_the_connection_after_the_log_is_on_disk() {
    let path = std::env::temp_dir().join(format!("mq-kv-shutdown-{}", std::process::id()));
    let log = path.clone();
    let addr = common::serve(move || {
        let mut store = Store::new(Config::default());
        store.aof = Some(Aof::open(&log, Fsync::EverySec, &mut store.dbs).unwrap());
        store
    });
    let mut client = Client::new(addr);
    assert_eq!(client.run("SET k v"), "+OK");
    assert!(
        client
            .run("SHUTDOWN SAVE NOSAVE")
            .starts_with("-ERR syntax")
    );
    assert!(client.run("SHUTDOWN ABORT").starts_with("-ERR"));
    client.send("SHUTDOWN NOSAVE");
    assert!(client.closed());
    assert!(std::fs::read(&path).unwrap().windows(1).any(|b| b == b"k"));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn monitor_shows_what_others_run() {
    let addr = start(Config::default);
    let mut monitor = Client::new(addr);
    let mut client = Client::new(addr);
    assert_eq!(monitor.run("MONITOR"), "+OK");
    client.run("SET k a\"b");
    client.run("CONFIG GET maxclients");
    client.run("AUTH secret");
    client.run("MULTI");
    client.run("INCR n");
    client.run("EXEC");

    let mut seen = Vec::new();

    for _ in 0..4 {
        let line = monitor.read();
        assert!(line.contains(" [0 127.0.0.1:"), "{line}");
        seen.push(line.split_once("] ").unwrap().1.to_string());
    }

    // Commands of administration are not shown, nor passwords. A queued
    // command is shown when it runs.
    assert_eq!(
        seen,
        [
            "\"SET\" \"k\" \"a\\\"b\"",
            "\"MULTI\"",
            "\"INCR\" \"n\"",
            "\"EXEC\""
        ]
    );
    assert_eq!(monitor.run("RESET"), "+RESET");
    client.run("SET after 1");
    assert_eq!(monitor.run("PING"), "+PONG");
}

#[test]
fn large_commands_and_replies_are_logged_apart() {
    let mut c = Client::new(start(Config::default));
    c.run("CONFIG SET slowlog-log-slower-than -1");
    c.run("CONFIG SET commandlog-request-larger-than 100");
    c.run("CONFIG SET commandlog-reply-larger-than 100");
    let large = "x".repeat(200);
    c.run(&format!("SET k {large}"));
    assert_eq!(c.run("COMMANDLOG LEN large-request"), ":1");
    assert_eq!(c.run("COMMANDLOG LEN large-reply"), ":0");
    c.run("GET k");
    assert_eq!(c.run("COMMANDLOG LEN large-reply"), ":1");
    assert!(c.run("COMMANDLOG GET 1 large-reply").contains("[GET k]"));
    assert_eq!(c.run("SLOWLOG LEN"), ":0");
    assert_eq!(c.run("COMMANDLOG RESET large-reply"), "+OK");
    assert_eq!(c.run("COMMANDLOG LEN large-reply"), ":0");
    assert!(c.run("COMMANDLOG LEN fast").starts_with("-ERR"));
    assert_eq!(c.run("LATENCY LATEST"), "[]");
    assert_eq!(c.run("LATENCY RESET"), ":0");
}

#[test]
fn connections_are_found_by_what_they_are() {
    let addr = start(Config::default);
    let mut admin = Client::new(addr);
    let (mut named, mut listener) = (Client::new(addr), Client::new(addr));
    admin.run("ACL SETUSER bob on >pw ~* &* +@all");
    let mut bob = Client::new(addr);
    bob.run("AUTH bob pw");
    named.run("CLIENT SETNAME job");
    named.run("SELECT 3");
    listener.run("SUBSCRIBE c");
    let mut found = |filter: &str| {
        let list = admin.run(&format!("CLIENT LIST {filter}"));
        assert!(!list.starts_with("-ERR"), "{filter}: {list}");
        list.lines().filter(|line| line.starts_with("id=")).count()
    };

    assert_eq!(found("SKIPME NO"), 4);
    assert_eq!(found("SKIPME YES"), 3);
    assert_eq!(found("NAME job"), 1);
    assert_eq!(found("NOT-NAME job"), 3);
    assert_eq!(found("DB 3"), 1);
    assert_eq!(found("USER bob"), 1);
    assert_eq!(found("TYPE pubsub"), 1);
    assert_eq!(found("TYPE normal USER bob"), 1);
    assert_eq!(found("TYPE replica"), 0);
    assert_eq!(found("MAXAGE 1000"), 0);
    assert_eq!(found("NAME job USER bob"), 0);

    for wrong in [
        "TYPE x",
        "ID",
        "ID 0",
        "ID x",
        "USER none",
        "MAXAGE 0",
        "WHAT 1",
        "NAME",
    ] {
        for command in ["CLIENT LIST", "CLIENT KILL"] {
            let reply = admin.run(&format!("{command} {wrong} SKIPME YES"));
            assert!(reply.starts_with('-'), "{command} {wrong}: {reply}");
        }
    }

    // Without saying so, no one closes their own connection this way.
    assert_eq!(admin.run("CLIENT KILL USER bob"), ":1");
    assert!(bob.closed());
    assert_eq!(admin.run("CLIENT KILL TYPE normal"), ":1");
    assert!(named.closed());
    assert_eq!(admin.run("CLIENT KILL 1.2.3.4:5"), "-ERR No such client");
    assert_eq!(admin.run("CLIENT KILL TYPE normal SKIPME no"), ":1");
    assert!(admin.closed());
    assert_eq!(
        Client::new(addr)
            .run("CLIENT LIST TYPE pubsub")
            .lines()
            .count(),
        1
    );
}

#[test]
fn memory_is_accounted_for() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    c.run("SET k v");
    let stats = c.run("MEMORY STATS");
    assert!(stats.contains("keys.count :1 "), "{stats}");
    assert!(stats.contains("dataset.bytes :"), "{stats}");
}

#[test]
fn refusals_are_logged() {
    let addr = start(Config::default);
    let (mut admin, mut bot) = (Client::new(addr), Client::new(addr));
    admin.run("ACL SETUSER bot on >pw ~bot:* +@string +@scripting +@transaction");
    assert!(bot.run("AUTH bot wrong").starts_with("-WRONGPASS"));
    bot.run("AUTH bot pw");
    assert_eq!(bot.run("SET bot:1 v"), "+OK");
    assert!(bot.run("GET other").starts_with("-NOPERM"));
    assert!(bot.run("GET other").starts_with("-NOPERM"));
    assert!(bot.run("HGET bot:1 f").starts_with("-NOPERM"));
    // Also what a script tries.
    let script = r#"MQ.EVAL kv_call("SADD",["bot:1","x"]) 1 bot:1"#;
    assert!(bot.run(script).starts_with('-'));

    let log = admin.run("ACL LOG");
    for part in [
        "[count :1 reason auth context toplevel object auth username bot ",
        "[count :2 reason key context toplevel object other username bot ",
        "[count :1 reason command context toplevel object hget username bot ",
        "[count :1 reason command context script object sadd username bot ",
    ] {
        assert!(log.contains(part), "{part}: {log}");
    }

    assert_eq!(admin.run("ACL LOG 1").matches("reason").count(), 1);
    assert_eq!(admin.run("ACL LOG RESET"), "+OK");
    assert_eq!(admin.run("ACL LOG"), "[]");
    let errors = admin.run("INFO errorstats clients");
    assert!(errors.contains("errorstat_NOPERM:count=3"), "{errors}");
    assert!(errors.contains("# Clients"), "{errors}");

    // However many different things are tried, only so many are kept.
    for n in 0..300 {
        bot.run(&format!("GET k{n}"));
    }

    assert_eq!(admin.run("ACL LOG 1000").matches("reason").count(), 128);
}

#[test]
fn users_are_shown_and_tried_out() {
    let addr = start(Config::default);
    let mut admin = Client::new(addr);
    // SHA-256 of "pw".
    let hash = "30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4";
    admin.run("ACL SETUSER bot >pw ~bot:* +@string -set");
    let user = admin.run("ACL GETUSER bot");
    assert!(user.contains(&format!("passwords [{hash}] ")), "{user}");
    assert!(
        user.contains("commands -@all +@string -set keys ~bot:* "),
        "{user}"
    );
    // Also while the user is off.
    assert_eq!(admin.run("ACL DRYRUN bot GET bot:1"), "+OK");
    assert!(admin.run("ACL DRYRUN bot SET bot:1 v").contains("'set'"));
    assert!(
        admin
            .run("ACL DRYRUN bot GET other")
            .contains("'other' key")
    );
    assert_eq!(admin.run(&format!("ACL SETUSER bot !{hash}")), "+OK");
    assert!(admin.run("ACL GETUSER bot").contains("passwords [] "));
    assert_eq!(admin.run("ACL GENPASS 9").len(), 3);
    assert_ne!(admin.run("ACL GENPASS"), admin.run("ACL GENPASS"));
}

#[test]
fn uses_can_be_kept_from_counting() {
    let addr = start(Config::default);
    let (mut quiet, mut other) = (Client::new(addr), Client::new(addr));
    other.run("SET k v");
    assert_eq!(quiet.run("CLIENT NO-TOUCH ON"), "+OK");
    std::thread::sleep(Duration::from_millis(2100));
    quiet.run("GET k");
    assert_ne!(quiet.run("OBJECT IDLETIME k"), ":0");
    other.run("GET k");
    assert_eq!(quiet.run("OBJECT IDLETIME k"), ":0");
}

#[test]
fn hits_and_misses_are_counted() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    let counted = |client: &mut Client, command: &str| {
        client.run("CONFIG RESETSTAT");
        client.run(command);
        let info = client.run("INFO stats");
        let field = |name: &str| -> u64 {
            let line = info.lines().find_map(|l| l.strip_prefix(name)).unwrap();
            line.trim().parse().unwrap()
        };
        (field("keyspace_hits:"), field("keyspace_misses:"))
    };
    client.run("SET k 5");
    client.run("SADD s a");

    for (command, hits, misses) in [
        ("GET k", 1, 0),
        ("GET none", 0, 1),
        // It was there, if not of the right type.
        ("GET s", 1, 0),
        ("MGET k none k", 2, 1),
        ("TTL k", 1, 0),
        ("OBJECT ENCODING k", 1, 0),
        // What only changes a key does not read it.
        ("SET k 5", 0, 0),
        ("INCR k", 0, 0),
        ("DEL none", 0, 0),
        // What does both reads it once.
        ("SET k 5 GET", 1, 0),
        ("SET none2 5 GET", 0, 1),
        ("GETSET k 5", 1, 0),
        ("COPY k k2 DB 3", 1, 0),
        ("BITFIELD k GET u8 0", 1, 0),
        ("BITFIELD k SET u8 0 1", 0, 0),
        ("SUNIONSTORE to s none", 1, 1),
        // The word is not an option here.
        ("SET k GET", 0, 0),
        ("SET k GET XX", 0, 0),
        ("SET k 5 XX GET", 1, 0),
        (r#"MQ.EVAL kv_call("GET",["k"]) 1 k"#, 1, 0),
        (r#"MQ.EVAL kv_call("SET",["k","1"]) 1 k"#, 0, 0),
        // The counts outlive the data.
        ("FLUSHALL", 0, 0),
    ] {
        assert_eq!(counted(&mut client, command), (hits, misses), "{command}");
    }

    client.run("GET none");
    client.run("SWAPDB 0 1");
    client.run("FLUSHALL");
    assert!(client.run("INFO stats").contains("keyspace_misses:1"));
}

#[test]
fn connections_are_told_apart_by_state_and_library() {
    let addr = start(Config::default);
    let mut admin = Client::new(addr);
    let mut others: Vec<_> = (0..4).map(|_| Client::new(addr)).collect();
    others[0].run("CLIENT SETINFO LIB-NAME redis-py");
    others[0].run("CLIENT SETINFO LIB-VER 8.2.1");
    others[1].run("CLIENT CAPA redirect");
    others[1].run("MULTI");
    others[2].run("SUBSCRIBE c");
    others[3].run("CLIENT TRACKING ON BCAST");
    others[3].run("CLIENT NO-TOUCH ON");
    others[3].run("CLIENT NO-EVICT ON");
    assert!(others[3].run("CLIENT INFO").contains(" multi=-1 "));

    for (filter, count) in [
        ("LIB-NAME redis-py", 1),
        ("NOT-LIB-NAME redis-py", 4),
        ("LIB-VER 8.2.1", 1),
        ("CAPA r", 1),
        ("FLAGS x", 1),
        ("FLAGS P", 1),
        ("FLAGS tBeT", 1),
        ("FLAGS tx", 0),
        ("FLAGS N", 2),
        ("NOT-FLAGS N", 3),
        ("IP 127.0.0.1", 5),
        ("NOT-IP 127.0.0.1", 0),
    ] {
        let list = admin.run(&format!("CLIENT LIST {filter}"));
        assert_eq!(list.matches("id=").count(), count, "{filter}: {list}");
    }

    assert!(admin.run("CLIENT LIST FLAGS ?").starts_with("-ERR Unknown"));
    // It would be kept for as long as the connection is open.
    let long = "x".repeat(2000);
    assert!(
        admin
            .run(&format!("CLIENT SETINFO LIB-NAME {long}"))
            .starts_with('-')
    );
    assert!(
        admin
            .run(&format!("CLIENT SETNAME {long}"))
            .starts_with('-')
    );
}

#[test]
fn the_keys_used_most_are_told() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    // Off, unless asked for.
    client.run("GET hot");
    assert_eq!(client.run("HOTKEYS GET"), "[]");
    assert!(client.run("CONFIG SET hotkeys-top-k 1001").starts_with('-'));
    assert!(
        client
            .run("CONFIG SET hotkeys-sampling-percentage 0")
            .starts_with('-')
    );
    assert!(
        client
            .run("CONFIG SET hotkeys-window-seconds 0")
            .starts_with('-')
    );
    client.run("CONFIG SET hotkeys-sampling-percentage 100 hotkeys-top-k 2");
    client.run("SELECT 3");

    // Until a whole window of this is over.
    let mut found = String::new();

    for round in 0..4000 {
        client.run("GET hot");
        client.run("SET hot v");
        client.run(r#"MQ.EVAL kv_call("GET",["warm"]) 1 warm"#);
        client.run("OBJECT ENCODING watched");
        client.run(&format!("GET cold{round}"));
        std::thread::sleep(Duration::from_millis(1));
        found = client.run("HOTKEYS GET");

        if found.contains("warm") {
            break;
        }
    }

    let (hot, warm) = (found.find("hot db :3 qps"), found.find("warm db :3 qps"));
    assert!(hot.is_some() && hot < warm, "{found}");
    assert_eq!(found.matches("qps").count(), 2, "{found}");

    client.run("FLUSHDB");
    assert_eq!(client.run("HOTKEYS GET"), "[]");
    client.run("CONFIG SET hotkeys-top-k 0");
    assert_eq!(client.run("HOTKEYS GET"), "[]");
    assert_eq!(client.run("HOTKEYS RESET"), "+OK");
}

#[test]
fn users_keep_to_their_databases() {
    const REFUSED: &str = "-NOPERM No permissions to access database";
    let addr = start(Config::default);
    let (mut admin, mut bot) = (Client::new(addr), Client::new(addr));
    admin.run("SET k zero");
    admin.run("ACL SETUSER bot on >pw ~* &* +@all -acl db=1,3");
    bot.run("AUTH bot pw");

    // It starts in one that it may not use, and may go from there.
    for refused in [
        "GET k",
        "SET k v",
        "DBSIZE",
        "KEYS *",
        "SCAN 0",
        "RANDOMKEY",
        "FLUSHDB",
        "FLUSHALL",
        "WATCH k",
        "SELECT 0",
        "SELECT 2",
        "MOVE k 1",
        "COPY k k DB 1",
        "SWAPDB 1 2",
        "SWAPDB 2 1",
        "BLPOP k 0",
        r#"MQ.EVAL kv_call("GET",["k"]) 1 k"#,
    ] {
        assert_eq!(bot.run(refused), REFUSED, "{refused}");
    }

    assert_eq!(bot.run("PING"), "+PONG");
    assert_eq!(bot.run("SELECT 1"), "+OK");
    assert_eq!(bot.run("SET k one"), "+OK");
    assert_eq!(bot.run("MOVE k 0"), REFUSED);
    assert_eq!(bot.run("COPY k k DB 0"), REFUSED);
    // Whichever of them it would go by.
    assert_eq!(bot.run("COPY k k DB 3 DB 0"), REFUSED);
    assert_eq!(bot.run("COPY k k DB 0 DB 3"), REFUSED);
    assert_eq!(bot.run("COPY k k DB 3"), ":1");
    assert_eq!(bot.run("SWAPDB 1 3"), "+OK");
    assert_eq!(admin.run("GET k"), "zero");

    let log = admin.run("ACL LOG 100");
    assert!(log.contains("reason database context toplevel"), "{log}");
    assert!(admin.run("ACL LIST").contains("db=1,3 +@all"));
    assert!(admin.run("ACL GETUSER bot").contains("databases db=1,3"));
    assert_eq!(
        admin.run("ACL DRYRUN bot GET k"),
        "User bot has no permissions to access database 0"
    );

    // A bad list changes nothing.
    for bad in ["db=", "db=1,", "db=,1", "db=x", "db=16", "db=-1"] {
        let reply = admin.run(&format!("ACL SETUSER bot {bad}"));
        assert!(reply.starts_with("-ERR"), "{bad}: {reply}");
    }

    assert_eq!(bot.run("GET k"), "one");
    admin.run("ACL SETUSER bot ResetDBs");
    assert!(admin.run("ACL LIST").contains("resetdbs +@all"));
    assert_eq!(bot.run("GET k"), REFUSED);
    admin.run("ACL SETUSER bot alldbs");
    assert_eq!(bot.run("SELECT 0"), "+OK");
    assert_eq!(bot.run("GET k"), "zero");
}

#[test]
fn a_transaction_keeps_to_the_databases_of_its_user() {
    let addr = start(Config::default);
    let (mut admin, mut bot) = (Client::new(addr), Client::new(addr));
    admin.run("SET k zero");
    admin.run("ACL SETUSER bot on >pw ~* +@all db=1");
    bot.run("AUTH bot pw");

    // What follows a queued `SELECT` runs in what it selects.
    bot.run("MULTI");
    assert_eq!(bot.run("SELECT 1"), "+QUEUED");
    assert_eq!(bot.run("SET k one"), "+QUEUED");
    assert_eq!(bot.run("EXEC"), "[+OK +OK]");

    bot.run("MULTI");
    assert!(bot.run("SELECT 0").starts_with("-NOPERM"));
    assert!(bot.run("EXEC").starts_with("-EXECABORT"));

    // The rules as they are when it runs decide.
    bot.run("MULTI");
    assert_eq!(bot.run("GET k"), "+QUEUED");
    admin.run("ACL SETUSER bot db=2");
    assert_eq!(
        bot.run("EXEC"),
        "[-NOPERM No permissions to access database]"
    );

    // A condition tells of the key, too.
    bot.run("MULTI");
    assert_eq!(bot.run("SELECT 2"), "+QUEUED");
    let reply = bot.run("EXEC IFEQ k one");
    assert!(
        reply.starts_with('-') && reply.contains("database"),
        "{reply}"
    );
}

#[test]
fn one_subcommand_can_be_allowed_or_refused() {
    let addr = start(Config::default);
    let (mut admin, mut bot) = (Client::new(addr), Client::new(addr));
    admin.run("ACL SETUSER bot on >pw +CONFIG|get +client|list +xinfo -xinfo|groups ~*");
    bot.run("AUTH bot pw");
    assert!(bot.run("CONFIG GET maxclients").contains("10000"));
    assert!(bot.run("config gEt maxclients").contains("10000"));
    assert!(bot.run("CLIENT LIST").contains("user=bot"));

    for (refused, name) in [
        ("CONFIG SET maxclients 5", "config|set"),
        ("CONFIG RESETSTAT", "config|resetstat"),
        ("CONFIG NOPE", "config"),
        ("CLIENT KILL TYPE normal", "client|kill"),
        ("XINFO GROUPS s", "xinfo|groups"),
        ("ACL LIST", "acl|list"),
        ("GET k", "get"),
    ] {
        let message = format!("-NOPERM User bot has no permissions to run the '{name}' command");
        assert_eq!(bot.run(refused), message, "{refused}");
    }

    assert!(admin.run("ACL LOG 20").contains("object config|set"));
    assert!(bot.run("XINFO STREAM s").contains("no such key"));
    let rules = "-@all +config|get +client|list +xinfo -xinfo|groups";
    assert!(admin.run("ACL LIST").contains(rules));

    // The later rule decides, and what it covers is no longer listed.
    admin.run("ACL SETUSER bot -config +xinfo");
    assert!(bot.run("CONFIG GET maxclients").starts_with("-NOPERM"));
    assert!(
        admin
            .run("ACL LIST")
            .contains("-@all +client|list -config +xinfo")
    );
    admin.run("ACL SETUSER bot +@all -config|set");
    assert!(bot.run("CONFIG SET maxclients 5").starts_with("-NOPERM"));
    assert!(bot.run("CONFIG GET maxclients").contains("10000"));

    // What everyone may do can still be refused by name.
    admin.run("ACL SETUSER bot -@all");
    assert_eq!(bot.run("PING"), "+PONG");
    assert!(bot.run("CLIENT ID").starts_with(':'));
    admin.run("ACL SETUSER bot -client|id -ping");
    assert!(bot.run("CLIENT ID").starts_with("-NOPERM"));
    assert!(bot.run("PING").starts_with("-NOPERM"));
    assert!(!bot.run("CLIENT GETNAME").starts_with('-'));

    for bad in [
        "+config|nope",
        "+nope|get",
        "+get|k",
        "+config|get|x",
        "+config|",
        "+|get",
    ] {
        let reply = admin.run(&format!("ACL SETUSER bot {bad}"));
        assert!(reply.starts_with("-ERR"), "{bad}: {reply}");
    }
}

#[test]
fn every_subcommand_listed_is_known() {
    let mut client = Client::new(start(Config::default));
    client.run("SET k v");
    client.run("XADD s 1-1 f v");

    for spec in mq_kv::command::table::COMMANDS {
        for sub in spec.command.subcommands() {
            // Those that would end the connection or stop it from replying.
            if ["KILL", "PAUSE", "REPLY"].contains(sub) {
                continue;
            }

            // It need not succeed, only do other than an unknown one.
            for rest in ["", " ON", " k", " s", " s g", " s g 0"] {
                let reply = client.run(&format!("{} {sub}{rest}", spec.name));
                let unknown = client.run(&format!("{} NOPE{rest}", spec.name));

                if reply != unknown {
                    break;
                }

                assert_ne!(rest, " s g 0", "{} {sub}: {reply}", spec.name);
            }
        }
    }
}

#[test]
fn commands_are_described() {
    let mut client = Client::new(start(Config::default));
    let get = client.run("COMMAND DOCS GET nope");
    assert!(
        get.starts_with("[get [summary Tells the string. group string"),
        "{get}"
    );
    assert!(get.contains("name key type key"), "{get}");
    assert!(
        client
            .run("COMMAND DOCS md.append")
            .contains("group markdown")
    );
    let config = client.run("COMMAND DOCS config");
    assert!(
        config.contains("subcommands [config|get [summary"),
        "{config}"
    );
    assert!(
        client
            .run("COMMAND DOCS CONFIG|SET")
            .starts_with("[config|set [")
    );
    assert_eq!(client.run("COMMAND DOCS config|nope"), "[]");
    assert_eq!(
        client.run("COMMAND GETKEYSANDFLAGS MEM.ADD notes text"),
        "[[notes [+RW +insert]]]"
    );
}

#[test]
fn the_use_of_memory_is_judged() {
    let mut c = Client::new(start(Config::default));
    let info = c.run("INFO memory");
    let resident = info.split("used_memory_rss:").nth(1).unwrap();
    let resident: String = resident.chars().take_while(char::is_ascii_digit).collect();
    assert!(resident.parse::<usize>().unwrap() > 0);

    assert_eq!(c.run("MEMORY PURGE"), "+OK");
    c.run("CONFIG SET maxmemory 1000");
    assert!(c.run("MEMORY DOCTOR").contains("Nearly full"));
    c.run("CONFIG SET maxmemory-policy allkeys-lru");
    assert!(!c.run("MEMORY DOCTOR").contains("Nearly full"));
    assert!(c.run("MEMORY NOPE").starts_with("-ERR unknown subcommand"));
}

#[test]
fn packing_data_together_changes_nothing() {
    let mut c = Client::new(start(Config::default));
    assert!(c.run("CONFIG SET activedefrag maybe").starts_with("-ERR"));

    for i in 0..300 {
        c.run(&format!("SET s{i} {}", "x".repeat(i)));
        c.run(&format!("HSET h{} f{i} {i}", i % 3));
        c.run(&format!("RPUSH l{} {i}", i % 3));
        c.run(&format!("SADD t{} m{i}", i % 3));
        c.run(&format!("ZADD z{} {i} m{i}", i % 3));
        c.run(&format!("XADD x{} {}-1 f {i}", i % 3, i + 1));
    }
    // Too large to be copied, so only its entry moves.
    c.run(&format!("SET large {}", "y".repeat(100_000)));
    c.run("EXPIRE s7 1000");
    c.run("HEXPIRE h1 1000 FIELDS 1 f1");
    c.run("XGROUP CREATE x1 g 0");
    c.run("XREADGROUP GROUP g me COUNT 5 STREAMS x1 >");
    c.run("SELECT 3");
    c.run("SET other db");
    c.run("SELECT 0");

    let digest = |c: &mut Client| {
        let mut all = Vec::new();
        for i in 0..300 {
            all.push(c.run(&format!("GET s{i}")));
        }
        for i in 0..3 {
            for f in i..300 {
                all.push(c.run(&format!("HGET h{i} f{f}")));
                all.push(c.run(&format!("SISMEMBER t{i} m{f}")));
            }
            all.push(c.run(&format!("LRANGE l{i} 0 -1")));
            all.push(c.run(&format!("ZRANGE z{i} 0 -1 WITHSCORES")));
            all.push(c.run(&format!("ZRANGE z{i} 50 90 BYSCORE")));
            all.push(c.run(&format!("XRANGE x{i} - +")));
        }
        all.push(c.run("GET large"));
        all.push(c.run("EXPIRETIME s7"));
        all.push(c.run("HEXPIRETIME h1 FIELDS 1 f1"));
        all.push(c.run("XPENDING x1 g"));
        all.push(c.run("DBSIZE"));
        c.run("SELECT 3");
        all.push(c.run("GET other"));
        c.run("SELECT 0");
        all
    };
    let before = digest(&mut c);

    c.run("CONFIG SET active-defrag-ignore-bytes 1 active-defrag-threshold-lower 1");
    assert_eq!(c.run("CONFIG SET activedefrag yes"), "+OK");
    let moved = |c: &mut Client| {
        let info = c.run("INFO memory");
        let hits = info.split("active_defrag_key_hits:").nth(1).unwrap();
        let hits: String = hits.chars().take_while(char::is_ascii_digit).collect();
        hits.parse::<usize>().unwrap()
    };
    let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while moved(&mut c) < 317 {
        assert!(std::time::Instant::now() < until, "nothing was moved");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    assert_eq!(digest(&mut c), before);
    // What was moved can still be changed and freed.
    c.run("ZADD z1 1000 m1");
    assert!(c.run("ZRANGE z1 -1 -1").contains("m1"));
    assert_eq!(c.run("FLUSHALL"), "+OK");
}

#[test]
fn a_kept_count_is_not_used_once_the_sketch_changes() {
    let mut c = Client::new(start(Config::default));
    let mut other = Client::new(start(Config::default));

    // Sparse at first, then dense.
    for i in 0..60 {
        let elements: Vec<String> = (0..50).map(|n| format!("e{i}-{n}")).collect();
        let add = format!("PFADD k {}", elements.join(" "));
        c.run(&add);
        other.run(&add);
        let count = c.run("PFCOUNT k");
        assert_eq!(c.run("PFCOUNT k"), count);
        // Two keys are always counted anew.
        assert_eq!(c.run("PFCOUNT k none"), count);
    }

    assert_eq!(c.run("PFCOUNT k"), other.run("PFCOUNT k"));
    c.run("PFADD more a b c d e f g");
    c.run("PFMERGE k more");
    assert_eq!(c.run("PFCOUNT k"), c.run("PFCOUNT k none"));

    // Counting changes nothing for one who watches the key.
    c.run("PFADD k new1 new2 new3 new4 new5");
    c.run("WATCH k");
    c.run("PFCOUNT k");
    c.run("MULTI");
    c.run("PING");
    assert!(c.run("EXEC").contains("PONG"));
}

#[test]
fn every_command_with_subcommands_explains_them() {
    let mut c = Client::new(start(Config::default));

    for spec in mq_kv::command::table::COMMANDS {
        let subs = spec.command.subcommands();

        if subs.is_empty() {
            continue;
        }

        let help = c.run(&format!("{} help", spec.name));
        assert!(help.contains("Subcommands are:"), "{}: {help}", spec.name);

        for sub in subs {
            assert!(help.contains(sub), "{} {sub}", spec.name);
        }
    }

    // A key may be called that.
    c.run("SET HELP me");
    assert_eq!(c.run("GET HELP"), "me");
}

#[test]
fn how_long_commands_take_is_told() {
    let mut c = Client::new(start(Config::default));

    for _ in 0..5 {
        c.run("GET a");
    }

    let times = c.run("LATENCY HISTOGRAM get nope");
    assert!(
        times.starts_with("[get [calls :5 histogram_usec ["),
        "{times}"
    );
    assert!(times.contains(" :5]"), "{times}");
    let all = c.run("INFO latencystats");
    assert!(all.contains("latency_percentiles_usec_get:p50="), "{all}");
    assert!(!c.run("INFO").contains("latency_percentiles"));

    assert!(c.run("LATENCY DOCTOR").contains("is off"));
    c.run("CONFIG SET latency-monitor-threshold 100000");
    assert!(c.run("LATENCY DOCTOR").contains("Nothing took"));

    // Without a use for it, nothing is timed.
    c.run("CONFIG SET latency-monitor-threshold 0 slowlog-log-slower-than -1");
    c.run("CONFIG RESETSTAT");
    c.run("GET a");
    assert_eq!(c.run("LATENCY HISTOGRAM get"), "[]");
}

#[test]
fn servers_with_the_same_users_have_the_same_digest() {
    let mut one = Client::new(start(Config::default));
    let mut two = Client::new(start(Config::default));
    let same = one.run("ACL DIGEST");
    assert_eq!((same.len(), &same), (64, &two.run("ACL DIGEST")));

    one.run("ACL SETROLE r +get");
    assert_ne!(one.run("ACL DIGEST"), same);
    two.run("ACL SETROLE r +get");
    assert_eq!(one.run("ACL DIGEST"), two.run("ACL DIGEST"));
}

/// How often `key` is used, as `OBJECT FREQ` tells it.
fn frequency(client: &mut Client, key: &str) -> u32 {
    let reply = client.run(&format!("OBJECT FREQ {key}"));
    reply.trim_start_matches(':').parse().unwrap()
}

#[test]
fn a_key_written_over_is_as_used_as_before_and_a_copy_is_new() {
    let mut client = Client::new(start(Config::default));
    client.run("CONFIG SET maxmemory-policy allkeys-lfu");

    for command in ["SADD s a", "ZADD z 1 a", "RPUSH l 2 1", "SET str a"] {
        client.run(command);
    }

    let used = |client: &mut Client| {
        client.run("DEL d");
        client.run("SADD d x");

        for _ in 0..500 {
            client.run("SCARD d");
        }

        let often = frequency(client, "d");
        assert!(often > 7, "{often}");
        often
    };

    for command in [
        "SUNIONSTORE d s",
        "SINTERSTORE d s",
        "SDIFFSTORE d s",
        "ZUNIONSTORE d 1 z",
        "ZRANGESTORE d z 0 -1",
        "SORT l STORE d",
        "BITOP NOT d str",
    ] {
        let often = used(&mut client);
        client.run(command);
        assert!(frequency(&mut client, "d") >= often, "{command}");
    }

    for command in ["COPY s d REPLACE", "RENAME s d"] {
        used(&mut client);
        client.run(command);
        assert!(frequency(&mut client, "d") <= 6, "{command}");
    }
}

#[test]
fn expired_keys_wait_for_the_source_in_import_mode() {
    let addr = start(Config::default);
    let (mut client, mut source) = (Client::new(addr), Client::new(addr));
    assert_eq!(
        source.run("CLIENT IMPORT-SOURCE ON"),
        "-ERR Server is not in import mode"
    );
    assert_eq!(client.run("CONFIG SET import-mode yes"), "+OK");
    assert_eq!(source.run("CLIENT IMPORT-SOURCE ON"), "+OK");
    assert!(source.run("CLIENT INFO").contains("flags=I"));

    for command in ["SET k v PX 30", "SET n 5 PX 30", "SET w 1 PX 30"] {
        assert_eq!(client.run(command), "+OK");
    }

    // Past the time, and past a cycle that would have removed them.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(client.run("GET k"), "$-1");
    assert_eq!(client.run("EXISTS k"), ":0");
    assert_eq!(client.run("DBSIZE"), ":3");
    // Reading left them, and the source sees them.
    assert_eq!(source.run("GET k"), "v");
    assert_eq!(source.run("PTTL k"), ":0");
    assert_eq!(source.run("INCR n"), ":6");
    // A write by another starts afresh.
    assert_eq!(client.run("INCR w"), ":1");
    assert_eq!(client.run("TTL w"), ":-1");
    // Also from a transaction.
    client.run("MULTI");
    client.run("GET k");
    client.run("EXEC");
    assert_eq!(source.run("EXISTS k"), ":1");

    assert_eq!(client.run("CONFIG SET import-mode no"), "+OK");
    assert_eq!(client.run("EXISTS k"), ":0");
    assert_eq!(client.run("GET k"), "$-1");
    assert_eq!(source.run("EXISTS k"), ":0");
}

#[test]
fn config_info_tells_what_settings_take() {
    let mut client = Client::new(start(Config::default));
    let one = client.run("CONFIG INFO maxmemory-samples");

    for part in ["maxmemory-samples", "numeric", "range", "64"] {
        assert!(one.contains(part), "{one}");
    }

    let policy = client.run("CONFIG INFO maxmemory-policy");
    assert!(
        policy.contains("enum") && policy.contains("volatile-ttl"),
        "{policy}"
    );
    assert!(client.run("CONFIG INFO databases").contains("immutable"));
    assert_eq!(client.run("CONFIG INFO nosuch"), "[]");
}

#[test]
fn path_hashes_travel_and_tell_of_their_changes() {
    let addr = start(Config::default);
    let (mut client, mut heard) = (Client::new(addr), Client::new(addr));
    assert_eq!(client.run("CONFIG SET notify-keyspace-events Ep"), "+OK");
    heard.send("SUBSCRIBE __keyevent@0__:phset __keyevent@0__:phdel");
    heard.read();
    heard.read();

    assert_eq!(client.run("PHSET k /a FIELDS 1 x 1"), "+OK");
    assert_eq!(client.run("PHSET k /a/b FIELDS 1 y 2"), "+OK");
    assert!(heard.read().contains("phset"));
    assert!(heard.read().contains("phset"));

    client.send("DUMP k");
    let payload = client.read_bytes().unwrap();
    let mut restore = Vec::new();
    mq_kv::resp::encode_command(
        &[
            b"RESTORE".to_vec(),
            b"copy".to_vec(),
            b"0".to_vec(),
            payload,
        ],
        &mut restore,
    );
    client.write(&restore);
    assert_eq!(client.read(), "+OK");
    assert_eq!(client.run("PHPREFIXES copy /a/b/c"), "[/a/b /a]");

    assert_eq!(client.run("PHDEL k /a x"), ":1");
    assert!(heard.read().contains("phdel"));
}

/// An address of this machine that is not its loopback, if it has one.
fn outward_address() -> Option<std::net::IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    // An address kept for documents. Nothing is sent: this only picks a route.
    socket.connect("192.0.2.1:9").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_loopback() && !ip.is_unspecified()).then_some(ip)
}

#[test]
fn without_a_password_only_this_machine_may_connect() {
    let Some(ip) = outward_address() else {
        eprintln!("skipped: no address but the loopback");
        return;
    };
    let listener = mio::net::TcpListener::bind((ip, 0).into()).unwrap();
    let outward = listener.local_addr().unwrap();
    std::thread::spawn(move || mq_kv::server::run(listener, Store::new(Config::default())));

    let mut refused = Client::new(outward);
    let said = refused.read();
    assert!(said.starts_with("-DENIED"), "{said}");
    assert!(refused.closed());

    // With the mode off, from the loopback or with a password, one is let in.
    let open: fn(&mut Config) = |c| c.protected_mode = false;
    let locked: fn(&mut Config) = |c| c.password = Some("p".into());

    for (change, hello) in [(open, "PING"), (locked, "AUTH p")] {
        let listener = mio::net::TcpListener::bind((ip, 0).into()).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut config = Config::default();
        change(&mut config);
        std::thread::spawn(move || mq_kv::server::run(listener, Store::new(config)));
        let reply = Client::new(addr).run(hello);
        assert!(reply == "+PONG" || reply == "+OK", "{reply}");
    }

    assert_eq!(Client::new(start(Config::default)).run("PING"), "+PONG");
}

#[test]
fn events_tell_only_what_changed_in_the_order_it_did() {
    let addr = start(Config::default);
    let (mut client, mut heard) = (Client::new(addr), Client::new(addr));
    assert_eq!(client.run("CONFIG SET notify-keyspace-events AE"), "+OK");
    heard.send("PSUBSCRIBE __keyevent@0__:*");
    heard.read();

    let mut told = |client: &mut Client, command: &str| {
        client.run(command);
        client.run("PUBLISH __keyevent@0__:end .");
        std::iter::from_fn(|| Some(heard.read()))
            .take_while(|message| !message.contains("__:end"))
            .map(|message| {
                let event = message.rsplit("__:").next().unwrap_or_default();
                event.trim_end_matches(']').to_string()
            })
            .collect::<Vec<_>>()
    };

    client.run("SADD s a b");
    client.run("SADD t a");
    // What the setup did.
    told(&mut client, "PING");
    assert_eq!(told(&mut client, "SMOVE s t a"), ["srem s"]);
    assert_eq!(
        told(&mut client, "SMOVE s t b"),
        ["srem s", "del s", "sadd t"]
    );

    client.run("ZADD z 1 a");
    told(&mut client, "PING");
    assert_eq!(client.run("WATCH z"), "+OK");
    assert_eq!(told(&mut client, "ZINCRBY z 0 a"), Vec::<String>::new());
    client.run("MULTI");
    assert_eq!(client.run("EXEC"), "[]");
    assert_eq!(told(&mut client, "ZINCRBY z 0 b"), ["zincr z"]);
}

#[test]
fn refusals_read_as_they_do_in_valkey() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    assert_eq!(
        c.run("NOPE a b"),
        "-ERR unknown command 'NOPE', with args beginning with: 'a' 'b'"
    );
    assert_eq!(
        c.run("SELECT x"),
        "-ERR value is not an integer or out of range"
    );
    assert_eq!(c.run("SELECT 99"), "-ERR DB index is out of range");
    assert!(
        c.run("HGETEX h FIELDS 0")
            .contains("wrong number of arguments")
    );
    assert!(c.run("SPOP s -1").ends_with("must be positive"));
    assert!(c.run("CONFIG SET nope 1").contains("Unknown option"));
    assert!(
        c.run("CONFIG SET maxmemory x")
            .contains("argument 'maxmemory'")
    );
    assert_eq!(c.run("MULTI"), "+OK");
    assert_eq!(
        c.run("WATCH k"),
        "-ERR Command 'watch' not allowed inside a transaction"
    );
}

#[test]
fn categories_keep_what_they_keep_in_valkey() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    let holds = |c: &mut Client, user: &str, command: &str| {
        c.run(&format!("ACL DRYRUN {user} {command}")) == "+OK"
    };
    assert_eq!(c.run("ACL SETUSER nowrite on +@all -@write ~*"), "+OK");
    assert!(!holds(&mut c, "nowrite", "CLUSTER FLUSHSLOT 1"));
    assert_eq!(c.run("ACL SETUSER safe on +@all -@dangerous ~*"), "+OK");
    assert!(!holds(&mut c, "safe", "CLUSTER REPLICAS x"));
    assert_eq!(c.run("ACL SETUSER conn on +@connection ~*"), "+OK");
    assert!(!holds(&mut c, "conn", "CLUSTER GETKEYSINSLOT 1 10"));
    assert!(holds(&mut c, "conn", "CLIENT LIST"));
    // Without a rule about it either, as it names keys.
    assert_eq!(c.run("ACL SETUSER one on +get ~mine:*"), "+OK");
    assert!(!holds(&mut c, "one", "CLUSTER GETKEYSINSLOT 1 10"));
}

#[test]
fn a_full_server_lets_groups_be_destroyed() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    assert_eq!(c.run("XGROUP CREATE s g $ MKSTREAM"), "+OK");
    assert_eq!(c.run("CONFIG SET maxmemory 1"), "+OK");
    assert!(c.run("XGROUP CREATE s h $").starts_with("-OOM"));
    assert!(c.run("XSETID s 9-9").starts_with("-OOM"));
    assert_eq!(c.run("XGROUP DESTROY s g"), ":1");
}

#[test]
fn new_and_missed_keys_are_told() {
    let addr = start(Config::default);
    let mut c = Client::new(addr);
    // `A` does not stand for them.
    assert_eq!(c.run("CONFIG SET notify-keyspace-events AEnm"), "+OK");
    assert_eq!(
        c.run("CONFIG GET notify-keyspace-events"),
        "[notify-keyspace-events AnEm]"
    );
    let mut listener = Client::new(addr);
    assert!(
        listener
            .run("PSUBSCRIBE __keyevent@0__:*")
            .contains("psubscribe")
    );
    let mut next = |event: &str, key: &str| {
        let told = listener.read();
        assert!(
            told.ends_with(&format!(":{event} {key}]")),
            "{event}: {told}"
        );
    };

    assert_eq!(c.run("GET k"), "$-1");
    next("keymiss", "k");
    assert_eq!(c.run("SET k v"), "+OK");
    next("new", "k");
    next("set", "k");
    // Written over, it is not new.
    assert_eq!(c.run("SET k w"), "+OK");
    next("set", "k");
    assert_eq!(c.run("RENAME k l"), "+OK");
    next("new", "l");
    next("rename_from", "k");
}
