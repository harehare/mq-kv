//! Starting from a configuration file, and writing back to it.

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use common::{Client, program, temp};

#[test]
fn the_file_sets_up_the_server_and_takes_what_changed() {
    let dir = temp("config-file");
    let file = dir.join("mq-kv.conf");
    let log = dir.join("with space.aof");
    let text = format!(
        "# ours\naof \"{}\"\nMaxMemory 100mb\ntimeout 30\nhotkeys-top-k 7\nrequirepass 'a b'\n",
        log.display()
    );
    std::fs::write(&file, &text).unwrap();
    let file_arg = file.to_str().unwrap();

    // What is given after the file wins.
    let (mut child, mut client) = program(&[file_arg, "--timeout", "60"]);
    assert!(client.run("PING").starts_with("-NOAUTH"));
    client.send_args(&["AUTH", "a b"]);
    assert_eq!(client.read(), "+OK");
    assert_eq!(client.run("CONFIG GET maxmemory"), "[maxmemory 104857600]");
    assert_eq!(client.run("CONFIG GET timeout"), "[timeout 60]");
    assert_eq!(client.run("CONFIG GET hotkeys-top-k"), "[hotkeys-top-k 7]");
    assert_eq!(client.run("SET k v"), "+OK");

    // Nothing has changed, so nothing is written.
    assert_eq!(client.run("CONFIG REWRITE"), "+OK");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), text);

    for command in [
        "CONFIG SET maxmemory 200mb",
        "CONFIG SET requirepass new#pass",
        "CONFIG SET slowlog-max-len 5",
        "CONFIG SET notify-keyspace-events KEA",
        "REPLICAOF 127.0.0.1 1",
        "CONFIG REWRITE",
    ] {
        assert_eq!(client.run(command), "+OK", "{command}");
    }

    let written = std::fs::read_to_string(&file).unwrap();
    assert!(written.starts_with("# ours\naof "), "{written}");
    assert!(
        written.contains("\nmaxmemory 209715200\ntimeout 30\n"),
        "{written}"
    );
    assert!(
        written.contains("\nrequirepass \"new#pass\"\n"),
        "{written}"
    );
    assert!(written.contains("\nreplicaof 127.0.0.1 1\n"), "{written}");

    // Changed back, and the line goes.
    assert_eq!(client.run("REPLICAOF NO ONE"), "+OK");
    assert_eq!(client.run("CONFIG REWRITE"), "+OK");
    assert!(
        !std::fs::read_to_string(&file)
            .unwrap()
            .contains("replicaof")
    );
    child.kill().unwrap();
    child.wait().unwrap();

    let (mut child, mut client) = program(&[file_arg]);
    assert_eq!(client.run("AUTH new#pass"), "+OK");
    assert_eq!(client.run("GET k"), "v");
    assert_eq!(client.run("CONFIG GET maxmemory"), "[maxmemory 209715200]");
    assert_eq!(
        client.run("CONFIG GET slowlog-max-len"),
        "[slowlog-max-len 5]"
    );
    assert_eq!(
        client.run("CONFIG GET notify-keyspace-events"),
        "[notify-keyspace-events AKE]"
    );
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_wrong_line_stops_the_start_and_is_pointed_at() {
    let dir = temp("config-file-wrong");
    let file = dir.join("bad.conf");

    for (line, said) in [
        ("nosuch 1", "cannot set 'nosuch'"),
        ("maxmemory lots", "line 2"),
        ("maxmemory 1 2", "line 2"),
        ("requirepass \"open", "unbalanced quotes"),
        ("check-aof x", "line 2"),
        ("maxclients many", "line 2"),
    ] {
        std::fs::write(&file, format!("# first\n{line}\n")).unwrap();
        let Output { status, stderr, .. } = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .arg(&file)
            .arg("127.0.0.1:0")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&stderr);
        assert!(!status.success(), "{line}");
        assert!(stderr.contains(said), "{line}: {stderr}");
    }

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn appendonly_logs_to_a_file_of_its_own_choosing() {
    let dir = common::temp("appendonly");
    let file = dir.join("server.conf");
    let serve = |conf: &str, args: &[&str]| {
        std::fs::write(&file, conf).unwrap();
        let mut child = {
            let _alone = common::starting();
            Command::new(env!("CARGO_BIN_EXE_mq-kv"))
                .current_dir(&dir)
                .arg(&file)
                .args(["--port", "0"])
                .args(args)
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let addr = lines.find_map(|line| {
            let line = line.unwrap();
            let addr = line.strip_prefix("mq-kv listening on ")?;
            Some(addr.parse::<std::net::SocketAddr>().unwrap())
        });
        (child, Client::new(addr.expect("it never listened")))
    };
    let stop = |mut child: std::process::Child| {
        child.kill().unwrap();
        child.wait().unwrap();
    };

    let (child, mut client) = serve("appendonly yes\nauto-aof-rewrite-min-size 64mb\n", &[]);
    client.run("SET kept 1");
    let size = client.run("CONFIG GET auto-aof-rewrite-min-size");
    assert_eq!(size, "[auto-aof-rewrite-min-size 67108864]");
    assert_eq!(client.run("CONFIG GET appendonly"), "[appendonly yes]");
    stop(child);
    assert!(dir.join("appendonly.aof").exists());

    // The command line has the last word, as over every line of the file.
    let (child, mut client) = serve("appendonly yes\n", &["--appendonly", "no"]);
    assert_eq!(client.run("GET kept"), "$-1");
    assert_eq!(client.run("CONFIG GET appendonly"), "[appendonly no]");
    stop(child);

    let (child, mut client) = serve("appendonly yes\n", &[]);
    assert_eq!(client.run("GET kept"), "1");
    stop(child);

    let (child, mut client) = serve("appendonly yes\naof other.aof\n", &[]);
    client.run("SET kept 2");
    stop(child);
    assert!(dir.join("other.aof").exists());

    std::fs::remove_dir_all(dir).unwrap();
}

/// A server started in `dir` with `conf`: what it said until it listened, and
/// the address, or all it said if it never did.
fn start_with(
    dir: &std::path::Path,
    conf: &str,
) -> (
    std::process::Child,
    Vec<String>,
    Option<std::net::SocketAddr>,
) {
    let file = dir.join("server.conf");
    std::fs::write(&file, conf).unwrap();
    let mut child = {
        let _alone = common::starting();
        Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .current_dir(dir)
            .arg("server.conf")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let mut said = Vec::new();
    let mut addr = None;

    for line in lines.by_ref() {
        let line = line.unwrap();
        addr = line
            .strip_prefix("mq-kv listening on ")
            .map(|a| a.parse().unwrap());
        said.push(line);

        if addr.is_some() {
            break;
        }
    }

    std::thread::spawn(move || lines.for_each(drop));
    (child, said, addr)
}

#[test]
fn a_file_of_valkey_is_taken_but_for_what_would_not_be_done() {
    let dir = common::temp("valkey-conf");
    std::fs::create_dir(dir.join("data")).unwrap();

    let conf = "port 0\nbind 127.0.0.1 -::1\ndir data\nappendonly yes\n\
                appendfilename \"kept.aof\"\ndatabases 16\ndaemonize no\nlogfile \"\"\n\
                hz 10\nclient-output-buffer-limit pubsub 32mb 8mb 60\n";
    let (mut child, said, addr) = start_with(&dir, conf);
    let addr = addr.unwrap_or_else(|| panic!("{said:?}"));
    let mut client = Client::new(addr);
    client.run("SET a 1");
    let there = client.run("CONFIG GET dir");
    let told = client.run("CONFIG GET port bind appendfilename");
    for part in [
        format!("port {}", addr.port()),
        "bind 127.0.0.1 -::1".into(),
        "appendfilename kept.aof".into(),
    ] {
        assert!(told.contains(&part), "{part}: {told}");
    }
    // None of them becomes a line of the file.
    assert_eq!(client.run("CONFIG REWRITE"), "+OK");
    assert_eq!(
        std::fs::read_to_string(dir.join("server.conf")).unwrap(),
        conf
    );
    let other = std::net::SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, addr.port()));

    // Where there is no IPv6, `-` lets the address be passed over.
    if said.iter().any(|line| line.contains("also listening on")) {
        assert_eq!(Client::new(other).run("GET a"), "1");
    }

    child.kill().unwrap();
    child.wait().unwrap();
    assert!(there.ends_with("data]"), "{there}");
    assert!(dir.join("data/kept.aof").exists());
    let ignored = "hz, client-output-buffer-limit";
    assert!(said.iter().any(|l| l.ends_with(ignored)), "{said:?}");

    // Valkey would have saved snapshots of this; here nothing is kept.
    let lost = |conf: &str| {
        let (mut child, said, addr) = start_with(&dir, conf);
        child.kill().ok();
        child.wait().unwrap();
        assert!(addr.is_some(), "{said:?}");
        said.iter().any(|l| l.contains("a restart loses all data"))
    };
    assert!(lost("port 0\n"));
    assert!(lost("port 0\nappendonly no\n"));
    assert!(!lost("port 0\nsave \"\"\n"));
    assert!(!lost("port 0\nappendonly yes\n"));

    for (line, why) in [
        ("daemonize yes", "only works as with 'no'"),
        ("databases 4", "only works as with '16'"),
        ("save 3600 1", "only works as with ''"),
        ("replica-priority 0", "only works as with '100'"),
        ("hzz 10", "cannot set 'hzz'"),
    ] {
        let (mut child, said, addr) = start_with(&dir, &format!("port 0\n{line}\n"));
        child.kill().ok();
        child.wait().unwrap();
        assert!(addr.is_none(), "{line}");
        assert!(said.iter().any(|l| l.contains(why)), "{line}: {said:?}");
    }

    // A log of Valkey's is not passed over for an empty one.
    let theirs = dir.join("data/appendonlydir");
    std::fs::create_dir(&theirs).unwrap();
    std::fs::write(theirs.join("appendonly.aof.manifest"), "").unwrap();
    let (mut child, said, addr) = start_with(&dir, "port 0\ndir data\nappendonly yes\n");
    child.kill().ok();
    child.wait().unwrap();
    assert!(addr.is_none());
    assert!(said.iter().any(|l| l.contains("log of Valkey")), "{said:?}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_log_is_turned_on_while_running() {
    let dir = common::temp("log-on");
    std::fs::write(dir.join("appendonly.aof"), "not of this data").unwrap();
    let (mut child, said, addr) = start_with(&dir, "port 0\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    client.run("SET before 1");
    client.run("MULTI");
    client.run("CONFIG SET appendonly yes");
    let refused = client.run("EXEC");
    assert!(refused.contains("not in a transaction"), "{refused}");

    let set = client.run("CONFIG SET appendfsync always appendonly yes");
    assert_eq!(set, "+OK");
    assert_eq!(client.run("CONFIG GET appendonly"), "[appendonly yes]");
    let policy = client.run("CONFIG GET appendfsync");
    assert_eq!(policy, "[appendfsync always]");
    client.run("INCR after");
    client.until("INFO persistence", |info| {
        info.contains("aof_rewrite_in_progress:0")
    });
    assert!(!dir.join("appendonly.aof.starting").exists());
    child.kill().unwrap();
    child.wait().unwrap();

    let (mut child, said, addr) = start_with(&dir, "port 0\nappendonly yes\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    assert_eq!(client.run("MGET before after"), "[1 1]");
    child.kill().unwrap();
    child.wait().unwrap();

    // What was there is kept, not written over.
    let kept = std::fs::read_dir(&dir).unwrap().flatten().any(|entry| {
        let name = entry.file_name().into_string().unwrap_or_default();
        name.starts_with("appendonly.aof.before-")
            && std::fs::read_to_string(entry.path()).unwrap() == "not of this data"
    });
    assert!(kept);

    // Stopped while the log is being started, it is completed first.
    std::fs::remove_file(dir.join("appendonly.aof")).unwrap();
    let (mut child, said, addr) = start_with(&dir, "port 0\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));

    for n in 0..5000 {
        client.run(&format!("SET key:{n} {n}"));
    }

    client.run("CONFIG SET appendonly yes");
    client.send("SHUTDOWN");
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }

        if Instant::now() > deadline {
            child.kill().unwrap();
            panic!("it did not stop");
        }

        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success());
    let (mut child, said, addr) = start_with(&dir, "port 0\nappendonly yes\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    assert_eq!(client.run("DBSIZE"), ":5000");
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_log_is_turned_off_while_running() {
    let dir = common::temp("log-off");
    let (mut child, said, addr) = start_with(&dir, "port 0\nappendonly yes\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));

    for n in 0..5000 {
        client.run(&format!("SET key:{n} {n}"));
    }

    // With a rewrite going on, which is dropped.
    client.run("BGREWRITEAOF");
    client.run("MULTI");
    client.run("CONFIG SET appendonly no");
    let refused = client.run("EXEC");
    assert!(refused.contains("not in a transaction"), "{refused}");
    assert_eq!(client.run("SET kept 1"), "+OK");

    // Waiting for more replicas than there are, and for the disk.
    let mut waiting = Client::new(addr.unwrap());
    waiting.run("SET waited 1");
    waiting.send("WAITAOF 1 1 0");
    client.until("INFO clients", |info| info.contains("blocked_clients:1"));
    assert_eq!(client.run("CONFIG SET appendonly no"), "+OK");
    assert!(waiting.read().contains("appendonly was turned off"));

    assert_eq!(client.run("CONFIG GET appendonly"), "[appendonly no]");
    let info = client.run("INFO persistence");
    assert!(info.contains("aof_enabled:0"), "{info}");
    assert!(info.contains("aof_rewrite_in_progress:0"), "{info}");
    assert!(!dir.join("appendonly.aof.rewrite").exists());
    assert_eq!(client.run("SET after 1"), "+OK");
    child.kill().unwrap();
    child.wait().unwrap();

    let (mut child, said, addr) = start_with(&dir, "port 0\nappendonly yes\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    assert_eq!(client.run("DBSIZE"), ":5002");
    assert_eq!(client.run("MGET kept waited after"), "[1 1 $-1]");

    // And on again: what is waited for is in the new log.
    client.run("CONFIG SET appendonly no");
    client.run("SET between 1");
    assert_eq!(client.run("CONFIG SET appendonly yes"), "+OK");
    assert_eq!(client.run("SET again 1"), "+OK");
    assert_eq!(client.run("WAITAOF 1 0 0"), "[:1 :0]");
    child.kill().unwrap();
    child.wait().unwrap();

    let (mut child, said, addr) = start_with(&dir, "port 0\nappendonly yes\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    assert_eq!(client.run("MGET between again"), "[1 1]");
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_log_that_cannot_be_started_is_given_up() {
    let dir = common::temp("log-failed");
    // Where the new file is to be written.
    std::fs::create_dir(dir.join("appendonly.aof.rewrite")).unwrap();
    let (mut child, said, addr) = start_with(&dir, "port 0\n");
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    assert_eq!(client.run("CONFIG SET appendonly yes"), "+OK");
    client.until("CONFIG GET appendonly", |reply| reply == "[appendonly no]");
    let info = client.run("INFO persistence");
    assert!(info.contains("aof_last_bgrewrite_status:err"), "{info}");
    assert_eq!(client.run("SET k 1"), "+OK");
    assert!(!dir.join("appendonly.aof").exists());
    assert!(!dir.join("appendonly.aof.starting").exists());
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

/// What only tells how the server behaves is not changed, nor written.
#[test]
fn settings_that_are_as_they_are_can_be_read() {
    let dir = common::temp("config-fixed");
    let conf = "port 0\nmin-slaves-max-lag 7\nreplica-read-only yes\n";
    let (mut child, said, addr) = start_with(&dir, conf);
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    let get = |client: &mut Client, name: &str| client.run(&format!("CONFIG GET {name}"));

    assert_eq!(get(&mut client, "tcp-keepalive"), "[tcp-keepalive 300]");
    assert_eq!(client.run("CONFIG SET tcp-keepalive 60"), "+OK");
    assert_eq!(get(&mut client, "tcp-keepalive"), "[tcp-keepalive 60]");
    assert_eq!(get(&mut client, "cluster-enabled"), "[cluster-enabled no]");
    assert_eq!(
        get(&mut client, "replica-read-only"),
        "[replica-read-only yes]"
    );
    let limit = get(&mut client, "proto-max-bulk-len");
    assert_eq!(limit, "[proto-max-bulk-len 536870912]");
    assert_eq!(
        get(&mut client, "min-replicas-max-lag"),
        "[min-replicas-max-lag 7]"
    );
    assert!(
        client
            .run("CONFIG SET replica-read-only no")
            .starts_with("-ERR")
    );
    assert_eq!(client.run("CONFIG SET min-slaves-to-write 1"), "+OK");
    assert_eq!(
        get(&mut client, "min-replicas-to-write"),
        "[min-replicas-to-write 1]"
    );

    assert_eq!(client.run("CONFIG REWRITE"), "+OK");
    child.kill().unwrap();
    child.wait().unwrap();
    let written = std::fs::read_to_string(dir.join("server.conf")).unwrap();
    assert!(written.contains("min-replicas-to-write 1"), "{written}");
    assert!(!written.contains("min-slaves-to-write"), "{written}");
    assert!(!written.contains("client-query-buffer-limit"), "{written}");
    let (mut child, said, addr) = start_with(&dir, &written);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(addr.is_some(), "{said:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// A value longer than a client may send stays once it has been taken: in the
/// log, and on a replica that would not take it from a client either.
#[test]
fn a_long_value_is_taken_up_to_the_limit_and_then_kept() {
    let dir = common::temp("long-values");
    let other = common::temp("long-values-replica");
    let conf = "port 0\nappendonly yes\n";
    let (mut child, said, addr) = start_with(&dir, conf);
    let addr = addr.unwrap_or_else(|| panic!("{said:?}"));
    let mut client = Client::new(addr);
    let conf = format!(
        "port 0\nproto-max-bulk-len 1mb\nreplicaof 127.0.0.1 {}\n",
        addr.port()
    );
    let (mut replica_child, said, replica) = start_with(&other, &conf);
    let mut replica = Client::new(replica.unwrap_or_else(|| panic!("{said:?}")));
    replica.until("INFO replication", |info| {
        info.contains("master_link_status:up")
    });

    // Longer than what was the limit, and than may wait to be sent before.
    let long = "v".repeat(300 * 1024 * 1024);
    client.send_args(&["SET", "long", &long]);
    assert_eq!(client.read(), "+OK");
    assert_eq!(client.run("STRLEN long"), format!(":{}", long.len()));
    client.send("GET long");
    assert_eq!(client.read_bytes().map(|v| v.len()), Some(long.len()));
    assert_eq!(client.run("APPEND long ab"), format!(":{}", long.len() + 2));
    let length = format!(":{}", long.len() + 2);
    replica.until("STRLEN long", |reply| reply == length);

    assert_eq!(client.run("CONFIG SET proto-max-bulk-len 1mb"), "+OK");
    assert!(client.run("APPEND long c").contains("proto-max-bulk-len"));
    assert!(
        client
            .run("SETRANGE s 1048576 c")
            .contains("proto-max-bulk-len")
    );
    assert!(
        client
            .run("SETBIT s 8388608 1")
            .starts_with("-ERR bit offset")
    );
    assert_eq!(client.run("SETBIT s 8388607 1"), ":0");
    client.write(b"*2\r\n$4\r\nECHO\r\n$1048577\r\n");
    assert!(client.read().contains("invalid bulk length"));
    child.kill().unwrap();
    child.wait().unwrap();
    replica_child.kill().unwrap();
    replica_child.wait().unwrap();

    let conf = "port 0\nappendonly yes\nproto-max-bulk-len 1mb\n";
    let (mut child, said, addr) = start_with(&dir, conf);
    let mut client = Client::new(addr.unwrap_or_else(|| panic!("{said:?}")));
    assert_eq!(client.run("STRLEN long"), length);
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    std::fs::remove_dir_all(other).unwrap();
}

#[test]
fn port_zero_takes_a_free_port_and_tells_which() {
    let mut child = {
        let _alone = common::starting();
        Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .args(["--port", "0"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let said = lines.find_map(|line| {
        let line = line.unwrap();
        let addr = line.strip_prefix("mq-kv listening on ")?;
        Some(addr.parse::<std::net::SocketAddr>().unwrap())
    });
    let addr = said.expect("it never listened");
    assert_ne!(addr.port(), 0);

    let mut client = Client::new(addr);
    assert_eq!(client.run("PING"), "+PONG");
    let port = format!("tcp_port:{}", addr.port());
    let info = client.run("INFO server");
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(info.contains(&port), "{info}");
}

#[test]
fn what_is_often_set_for_valkey_or_redis_does_not_stop_the_start() {
    let dir = common::temp("valkey-conf-more");
    let conf = "port 0\nsave \"\"\nio-threads 1\nio-threads-do-reads no\nlfu-log-factor 10\n\
                hash-max-ziplist-entries 512\nserver-cpulist 0-3\nmaxmemory-clients 0\n\
                tls-port 0\nunixsocket \"\"\nslave-read-only yes\nmasteruser someone\n\
                masterauth secret\nrepl-timeout 120\nrepl-ping-replica-period 5\n\
                cluster-require-full-coverage yes\nshutdown-on-sigterm default\n";
    let (mut child, said, addr) = start_with(&dir, conf);
    child.kill().ok();
    child.wait().unwrap();
    assert!(addr.is_some(), "{said:?}");

    // What would be wanted and is not there still stops it.
    for line in [
        "tls-port 6390",
        "unixsocket /tmp/s",
        "maxmemory-clients 1gb",
        "cluster-require-full-coverage no",
        "shutdown-timeout 10",
    ] {
        let (mut child, said, addr) = start_with(&dir, &format!("port 0\n{line}\n"));
        child.kill().ok();
        child.wait().unwrap();
        assert!(addr.is_none(), "{line}: {said:?}");
    }

    std::fs::remove_dir_all(dir).unwrap();
}
