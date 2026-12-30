//! Cluster mode, as a client of it sees it.

use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use mq_kv::slot::Slot;

mod common;
use common::{Client, program, temp};

fn start(name: &str) -> (std::process::Child, Client) {
    let dir = temp(name);
    let file = dir.join("nodes.conf");
    program(&[
        "--cluster-enabled",
        "yes",
        "--cluster-config-file",
        file.to_str().unwrap(),
    ])
}

#[test]
fn a_server_takes_only_the_keys_of_its_slots() {
    let (mut server, mut client) = start("cluster-alone");
    assert_eq!(client.run("GET foo"), "-CLUSTERDOWN Hash slot not served");

    let foo = Slot::of(b"foo").get();
    assert_eq!(client.run(&format!("CLUSTER ADDSLOTS {foo}")), "+OK");
    assert_eq!(client.run("GET foo"), "-CLUSTERDOWN The cluster is down");
    let busy = format!("-ERR Slot {foo} is already busy");
    assert_eq!(client.run(&format!("CLUSTER ADDSLOTS {foo}")), busy);
    assert_eq!(client.run(&format!("CLUSTER DELSLOTS {foo}")), "+OK");

    assert_eq!(client.run("CLUSTER ADDSLOTSRANGE 0 16383"), "+OK");
    assert_eq!(client.run("SET foo 1"), "+OK");
    assert_eq!(client.run("MSET {a}x 1 {a}y 2"), "+OK");
    let crossed = "-CROSSSLOT Keys in request don't hash to the same slot";
    assert_eq!(client.run("MGET foo bar"), crossed);
    assert_eq!(client.run(&format!("CLUSTER COUNTKEYSINSLOT {foo}")), ":1");
    assert_eq!(
        client.run(&format!("CLUSTER GETKEYSINSLOT {foo} 9")),
        "[foo]"
    );

    // One command at a time may be fine, and the transaction not.
    assert_eq!(client.run("MULTI"), "+OK");
    assert_eq!(client.run("SET foo 2"), "+QUEUED");
    assert_eq!(client.run("SET bar 2"), "+QUEUED");
    assert_eq!(client.run("EXEC"), crossed);
    assert_eq!(client.run("GET foo"), "1");

    for refused in ["SELECT 1", "MOVE foo 1", "COPY foo foo2 DB 1"] {
        assert_eq!(client.run(refused), "-ERR DB index is out of range");
    }

    for refused in ["SWAPDB 0 1", "SORT l BY w_*", "REPLICAOF 127.0.0.1 1"] {
        assert!(client.run(refused).contains("cluster mode"), "{refused}");
    }

    assert!(client.run("CLUSTER INFO").contains("cluster_state:ok"));
    assert!(client.run("INFO cluster").contains("cluster_enabled:1"));
    assert!(
        client
            .run("CLUSTER NODES")
            .contains("myself,master - 0 0 0 connected 0-16383")
    );

    server.kill().unwrap();
    server.wait().unwrap();
}

#[test]
fn slots_outlast_a_restart() {
    let dir = temp("cluster-restart");
    let file = dir.join("nodes.conf");
    let args = [
        "--cluster-enabled",
        "yes",
        "--cluster-config-file",
        file.to_str().unwrap(),
    ];
    let (mut server, mut client) = program(&args);
    assert_eq!(client.run("CLUSTER ADDSLOTSRANGE 5 9"), "+OK");
    let id = client.run("CLUSTER MYID");
    server.kill().unwrap();
    server.wait().unwrap();

    let (mut server, mut client) = program(&args);
    assert_eq!(client.run("CLUSTER MYID"), id);
    assert!(
        client
            .run("CLUSTER NODES")
            .trim_end()
            .ends_with("connected 5-9")
    );
    server.kill().unwrap();
    server.wait().unwrap();
}

#[test]
fn a_slot_is_flushed_and_reports_of_failure_are_counted() {
    let (mut server, mut client) = start("cluster-flushslot");
    assert_eq!(client.run("CLUSTER ADDSLOTSRANGE 0 16383"), "+OK");
    let slot = Slot::of(b"{t}").get();
    assert_eq!(client.run("MSET {t}a 1 {t}b 2"), "+OK");
    assert_eq!(client.run("SET other 1"), "+OK");

    let flush = format!("CLUSTER FLUSHSLOT {slot}");
    assert_eq!(client.run(&format!("{flush} NOW")), "-ERR syntax error");
    assert!(
        client
            .run("CLUSTER FLUSHSLOT 16384")
            .starts_with("-ERR Invalid")
    );
    assert_eq!(client.run(&format!("{flush} ASYNC")), "+OK");
    assert_eq!(client.run("DBSIZE"), ":1");
    assert_eq!(client.run("GET other"), "1");

    let me = client.run("CLUSTER MYID");
    let reports = format!("CLUSTER COUNT-FAILURE-REPORTS {me}");
    assert_eq!(client.run(&reports), ":0");
    let unknown = client.run("CLUSTER COUNT-FAILURE-REPORTS nobody");
    assert!(unknown.starts_with("-ERR Unknown node"), "{unknown}");
    server.kill().unwrap();
    server.wait().unwrap();
}

#[test]
fn without_cluster_mode_there_is_no_cluster() {
    let (mut server, mut client) = program(&[]);
    assert_eq!(client.run("CLUSTER KEYSLOT foo"), ":12182");
    assert!(
        client
            .run("CLUSTER NODES")
            .contains("cluster support disabled")
    );
    assert_eq!(client.run("MGET foo bar"), "[$-1 $-1]");
    server.kill().unwrap();
    server.wait().unwrap();
}

const PASSWORD: &str = "a password";

/// Stopped when dropped, so that a test that fails leaves none running.
struct Server(std::process::Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A server of a cluster that asks for a password, on `port` or a free one.
fn member(dir: &std::path::Path, n: usize, at: Option<&str>) -> (Server, Client) {
    member_with(dir, n, at, &[])
}

fn member_with(
    dir: &std::path::Path,
    n: usize,
    at: Option<&str>,
    more: &[&str],
) -> (Server, Client) {
    let file = dir.join(format!("{n}.conf"));
    let at = at.map_or_else(|| common::free_addr().to_string(), str::to_string);
    let child = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["--cluster-enabled", "yes", "--cluster-config-file"])
        .arg(file)
        .args(more)
        .args(["--requirepass", PASSWORD, "--primaryauth", PASSWORD, &at])
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let addr = at.parse().unwrap();
    let started = Instant::now();

    while TcpStream::connect(addr).is_err() {
        assert!(started.elapsed() < Duration::from_secs(10), "no server");
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut client = Client::new(addr);
    client.send_args(&["AUTH", PASSWORD]);
    assert_eq!(client.read(), "+OK");
    (Server(child), client)
}

#[test]
fn servers_that_meet_agree_on_who_has_what() {
    let dir = temp("cluster-three");
    let at: Vec<String> = (0..3).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..3).map(|n| member(&dir, n, Some(&at[n]))).collect();
    let ranges = ["0 5460", "5461 10922", "10923 16383"];

    for (n, (_, client)) in servers.iter_mut().enumerate() {
        let added = client.run(&format!("CLUSTER ADDSLOTSRANGE {}", ranges[n]));
        assert_eq!(added, "+OK");
        assert_eq!(
            client.run(&format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1)),
            "+OK"
        );
    }

    // The first is told of the others, and they learn of each other from it.
    for other in &at[1..] {
        let (ip, port) = other.rsplit_once(':').unwrap();
        let met = servers[0].1.run(&format!("CLUSTER MEET {ip} {port}"));
        assert_eq!(met, "+OK");
    }

    for (_, client) in &mut servers {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:3")
        });
    }

    // `foo` is in slot 12182, the third's.
    let moved = format!("-MOVED 12182 {}", at[2]);
    assert_eq!(servers[0].1.run("SET foo 1"), moved);
    assert_eq!(servers[1].1.run("GET foo"), moved);
    assert_eq!(servers[2].1.run("SET foo 1"), "+OK");
    // Queued, a command of another's ends the transaction.
    assert_eq!(servers[0].1.run("MULTI"), "+OK");
    assert_eq!(servers[0].1.run("GET foo"), moved);
    assert!(servers[0].1.run("EXEC").starts_with("-EXECABORT"));

    // A message published to one reaches the subscribers of another.
    let mut listener = Client::new(at[1].parse().unwrap());
    listener.send_args(&["AUTH", PASSWORD]);
    listener.read();
    listener.send("SUBSCRIBE news");
    listener.read();
    servers[0].1.run("PUBLISH news hello");
    assert_eq!(listener.read(), "[message news hello]");

    // One that was away comes back as itself.
    let id = servers[2].1.run("CLUSTER MYID");
    drop(servers.pop());
    servers[0]
        .1
        .until("CLUSTER NODES", |nodes| nodes.contains("disconnected"));
    servers.push(member(&dir, 2, Some(&at[2])));
    assert_eq!(servers[2].1.run("CLUSTER MYID"), id);
    servers[0]
        .1
        .until("CLUSTER NODES", |nodes| !nodes.contains("disconnected"));

    // A forgotten one is not taken back from what the others still say.
    let third = servers[2].1.run("CLUSTER MYID");
    assert_eq!(servers[0].1.run(&format!("CLUSTER FORGET {third}")), "+OK");
    std::thread::sleep(Duration::from_millis(1500));
    assert!(!servers[0].1.run("CLUSTER NODES").contains(&third));
}

#[test]
fn epochs_stop_at_the_largest_number() {
    let (mut server, mut client) = start("cluster-epoch");
    let most = u64::MAX;
    assert_eq!(
        client.run(&format!("CLUSTER SET-CONFIG-EPOCH {most}")),
        "+OK"
    );
    // Another server with as high an epoch, so there is a higher one to ask for.
    let other = "f".repeat(40);
    let record = format!("{other} 127.0.0.1 1 {most} 1 {other} -");
    client.send_args(&["CLUSTER", "GOSSIP", "MEET", "127.0.0.1", &record]);
    client.read();

    assert_eq!(client.run("CLUSTER BUMPEPOCH"), "+BUMPED");
    assert_eq!(client.run("CLUSTER ADDSLOTS 1"), "+OK");
    let info = client.run("CLUSTER INFO");
    assert!(info.contains(&format!("cluster_my_epoch:{most}")), "{info}");

    server.kill().unwrap();
    server.wait().unwrap();
}

#[test]
fn a_replica_takes_over_from_a_primary_that_fails() {
    let dir = temp("cluster-failover");
    let quick = ["--cluster-node-timeout", "1000"];
    let at: Vec<String> = (0..4).map(|_| common::free_addr().to_string()).collect();
    let start = |n: usize| member_with(&dir, n, Some(&at[n]), &quick);
    let mut servers: Vec<_> = (0..4).map(start).collect();
    let ranges = ["0 5460", "5461 10922", "10923 16383"];

    for (n, (_, client)) in servers.iter_mut().take(3).enumerate() {
        let added = client.run(&format!("CLUSTER ADDSLOTSRANGE {}", ranges[n]));
        assert_eq!(added, "+OK");
        assert_eq!(
            client.run(&format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1)),
            "+OK"
        );
    }

    for other in &at[1..] {
        let (ip, port) = other.rsplit_once(':').unwrap();
        let met = servers[0].1.run(&format!("CLUSTER MEET {ip} {port}"));
        assert_eq!(met, "+OK");
    }

    for (_, client) in &mut servers {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:4")
        });
    }

    // The fourth copies the third, which has `foo`. With so short a timeout, a
    // busy machine may have the cluster down for a moment.
    servers[2].1.until("SET foo 1", |reply| reply == "+OK");
    let third = servers[2].1.run("CLUSTER MYID");
    let replicate = format!("CLUSTER REPLICATE {third}");
    assert!(servers[1].1.run(&replicate).contains("must be empty"));
    assert_eq!(servers[3].1.run(&replicate), "+OK");
    servers[3]
        .1
        .until("INFO replication", |i| i.contains("master_link_status:up"));

    // It sends clients to its primary, unless they ask to read what it has.
    let moved = format!("-MOVED 12182 {}", at[2]);
    assert_eq!(servers[3].1.run("GET foo"), moved);
    assert_eq!(servers[3].1.run("READONLY"), "+OK");
    assert_eq!(servers[3].1.run("GET foo"), "1");
    assert_eq!(servers[3].1.run("SET foo 2"), moved);
    assert_eq!(servers[3].1.run("READWRITE"), "+OK");
    assert_eq!(servers[3].1.run("GET foo"), moved);
    let port = at[3].rsplit_once(':').unwrap().1;
    servers[0]
        .1
        .until("CLUSTER SLOTS", |slots| slots.contains(port));

    let fourth = servers[3].1.run("CLUSTER MYID");
    let replicas = servers[0].1.run(&format!("CLUSTER REPLICAS {third}"));
    assert!(replicas.contains(&fourth), "{replicas}");

    // The third dies: the fourth takes its slots, with its data.
    drop(servers.remove(2));
    servers[2]
        .1
        .until("INFO replication", |i| i.contains("role:master"));
    let moved = format!("-MOVED 12182 {}", at[3]);
    servers[0].1.until("GET foo", |reply| reply == moved);
    servers[2]
        .1
        .until("CLUSTER INFO", |i| i.contains("cluster_state:ok"));
    assert_eq!(servers[2].1.run("GET foo"), "1");
    assert_eq!(servers[2].1.run("SET foo 2"), "+OK");

    // The third comes back, and copies the one that took its place.
    servers.push(start(2));
    servers[3]
        .1
        .until("INFO replication", |i| i.contains("master_link_status:up"));
    assert_eq!(servers[3].1.run("READONLY"), "+OK");
    servers[3].1.until("GET foo", |reply| reply == "2");
    let follows = format!("slave {fourth}");
    servers[0]
        .1
        .until("CLUSTER NODES", |nodes| nodes.contains(&follows));

    // And takes over in turn.
    drop(servers.remove(2));
    servers[2]
        .1
        .until("INFO replication", |i| i.contains("role:master"));
    servers[2].1.until("GET foo", |reply| reply == "2");

    // A primary that stood still while it was replaced takes no writes after.
    #[cfg(unix)]
    {
        servers.push(start(3));
        servers[3]
            .1
            .until("INFO replication", |i| i.contains("master_link_status:up"));
        let signal = |server: &Server, name: &str| {
            let pid = server.0.id().to_string();
            let sent = Command::new("kill").args([name, &pid]).status().unwrap();
            assert!(sent.success());
        };
        signal(&servers[2].0, "-STOP");
        servers[3]
            .1
            .until("INFO replication", |i| i.contains("role:master"));
        signal(&servers[2].0, "-CONT");

        for _ in 0..20 {
            let reply = servers[2].1.run("SET foo stale");
            assert!(
                reply.starts_with("-MOVED") || reply.starts_with("-CLUSTERDOWN"),
                "{reply}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// The file is written aside, which may hold back a reply and those after it,
/// but never changes their order.
#[test]
fn what_setslot_changed_is_in_the_file_when_it_is_answered() {
    let dir = temp("cluster-setslot-file");
    let at: Vec<String> = (0..2).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..2).map(|n| member(&dir, n, Some(&at[n]))).collect();
    let [first, second] = &mut servers[..] else {
        unreachable!();
    };
    let (from, to) = (&mut first.1, &mut second.1);
    assert_eq!(from.run("CLUSTER ADDSLOTSRANGE 0 16383"), "+OK");
    let (ip, port) = at[1].rsplit_once(':').unwrap();
    assert_eq!(from.run(&format!("CLUSTER MEET {ip} {port}")), "+OK");
    from.until("CLUSTER INFO", |info| {
        info.contains("cluster_known_nodes:2")
    });
    let target = to.run("CLUSTER MYID");
    let file = || std::fs::read_to_string(dir.join("0.conf")).unwrap();

    for slot in 0..20 {
        from.send(&format!("CLUSTER SETSLOT {slot} MIGRATING {target}"));
        from.send("PING");
        from.send(&format!("CLUSTER SETSLOT {slot} STABLE"));
        from.send("ECHO last");
        assert_eq!(from.read(), "+OK");
        assert_eq!(from.read(), "+PONG");
        assert_eq!(from.read(), "+OK");
        assert_eq!(from.read(), "last");

        let migrating = format!("CLUSTER SETSLOT {slot} MIGRATING {target}");
        assert_eq!(from.run(&migrating), "+OK");
        let line = format!("moving {slot}>{target}\n");
        assert!(file().contains(&line), "not written: {line}");
    }
}

#[test]
fn a_slot_moves_with_its_keys() {
    let dir = temp("cluster-move");
    let at: Vec<String> = (0..2).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..2).map(|n| member(&dir, n, Some(&at[n]))).collect();
    let [first, second] = &mut servers[..] else {
        unreachable!();
    };
    let (from, to) = (&mut first.1, &mut second.1);
    assert_eq!(from.run("CLUSTER ADDSLOTSRANGE 0 16383"), "+OK");
    let (ip, port) = at[1].rsplit_once(':').unwrap();
    assert_eq!(from.run(&format!("CLUSTER MEET {ip} {port}")), "+OK");

    for client in [&mut *from, &mut *to] {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:2")
        });
    }

    let (source, target) = (from.run("CLUSTER MYID"), to.run("CLUSTER MYID"));
    let slot = Slot::of(b"{t}").get();
    assert_eq!(from.run("SET {t}a 1"), "+OK");
    assert_eq!(from.run("SET {t}b 2"), "+OK");

    let importing = format!("CLUSTER SETSLOT {slot} IMPORTING {source}");
    let migrating = format!("CLUSTER SETSLOT {slot} MIGRATING {target}");
    assert_eq!(to.run(&importing), "+OK");
    assert_eq!(from.run(&migrating), "+OK");
    assert!(
        from.run("CLUSTER NODES")
            .contains(&format!("[{slot}->-{target}]"))
    );
    assert!(
        to.run("CLUSTER NODES")
            .contains(&format!("[{slot}-<-{source}]"))
    );

    // What is still here is answered here, and what is not is asked for there.
    let ask = format!("-ASK {slot} {}", at[1]);
    let moved = format!("-MOVED {slot} {}", at[0]);
    assert_eq!(from.run("GET {t}a"), "1");
    assert_eq!(from.run("SET {t}new 3"), ask);
    assert_eq!(to.run("GET {t}a"), moved);

    let migrate = format!("MIGRATE {ip} {port} {{t}}a 0 5000 AUTH");
    let mut command: Vec<&str> = migrate.split(' ').collect();
    command.push(PASSWORD);
    from.send_args(&command);
    assert_eq!(from.read(), "+OK");

    assert_eq!(from.run("GET {t}a"), ask);
    assert_eq!(from.run("GET {t}b"), "2");
    let again = "-TRYAGAIN Multiple keys request during rehashing of slot";
    assert_eq!(from.run("MGET {t}a {t}b"), again);

    // Only the command after `ASKING` is taken, or the transaction it begins.
    assert_eq!(to.run("ASKING"), "+OK");
    assert_eq!(to.run("GET {t}a"), "1");
    assert_eq!(to.run("GET {t}a"), moved);
    assert_eq!(to.run("ASKING"), "+OK");
    assert_eq!(to.run("MGET {t}a {t}b"), again);
    assert_eq!(to.run("ASKING"), "+OK");
    assert_eq!(to.run("MULTI"), "+OK");
    assert_eq!(to.run("SET {t}a 10"), "+QUEUED");
    assert_eq!(to.run("INCR {t}a"), "+QUEUED");
    assert_eq!(to.run("EXEC"), "[+OK :11]");
    assert_eq!(to.run("GET {t}a"), moved);

    let held = "-ERR Can't assign hashslot";
    let give = format!("CLUSTER SETSLOT {slot} NODE {target}");
    assert!(from.run(&give).starts_with(held));

    // One that waits for a key of the slot is sent on with it.
    let mut waiting = Client::new(at[0].parse().unwrap());
    waiting.send_args(&["AUTH", PASSWORD]);
    assert_eq!(waiting.read(), "+OK");
    let migrate = format!("MIGRATE {ip} {port} {{t}}b 0 5000 AUTH");
    let mut command: Vec<&str> = migrate.split(' ').collect();
    command.push(PASSWORD);
    from.send_args(&command);
    assert_eq!(from.read(), "+OK");
    assert_eq!(from.run(&format!("CLUSTER SETSLOT {slot} STABLE")), "+OK");
    waiting.send("BLPOP {t}list 0");
    std::thread::sleep(Duration::from_millis(100));

    assert_eq!(to.run(&give), "+OK");
    assert_eq!(from.run(&give), "+OK");
    let moved = format!("-MOVED {slot} {}", at[1]);
    assert_eq!(waiting.read(), moved);
    assert_eq!(from.run("GET {t}b"), moved);
    assert_eq!(to.run("GET {t}b"), "2");
    assert!(!to.run("CLUSTER NODES").contains(&format!("[{slot}")));
}

#[test]
fn a_replica_takes_over_when_asked_and_no_write_is_lost() {
    let dir = temp("cluster-manual-failover");
    let at: Vec<String> = (0..4).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..4).map(|n| member(&dir, n, Some(&at[n]))).collect();
    let ranges = ["0 5460", "5461 10922", "10923 16383"];

    for (n, (_, client)) in servers.iter_mut().take(3).enumerate() {
        let added = client.run(&format!("CLUSTER ADDSLOTSRANGE {}", ranges[n]));
        assert_eq!(added, "+OK");
        let epoch = format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1);
        assert_eq!(client.run(&epoch), "+OK");
    }

    for other in &at[1..] {
        let (ip, port) = other.rsplit_once(':').unwrap();
        let met = servers[0].1.run(&format!("CLUSTER MEET {ip} {port}"));
        assert_eq!(met, "+OK");
    }

    for (_, client) in &mut servers {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:4")
        });
    }

    let third = servers[2].1.run("CLUSTER MYID");
    assert!(
        servers[2]
            .1
            .run("CLUSTER FAILOVER")
            .contains("to a replica")
    );
    let replicate = format!("CLUSTER REPLICATE {third}");
    assert_eq!(servers[3].1.run(&replicate), "+OK");
    servers[3]
        .1
        .until("INFO replication", |i| i.contains("master_link_status:up"));

    // `foo` is the third's. It is counted up while the two change places, by
    // whichever of them takes it.
    let mut count = 0;
    let mut primary = 2;

    for (round, mode) in ["", " FORCE", " TAKEOVER"].into_iter().enumerate() {
        let replica = 5 - primary;
        let follows = format!("master_port:{}", at[primary].rsplit_once(':').unwrap().1);
        servers[replica].1.until("INFO replication", |i| {
            i.contains(&follows) && i.contains("master_link_status:up")
        });

        // One write is there however fast the two change places.
        count += 1;
        let written = servers[primary].1.run("INCR foo");

        if mode.is_empty() {
            assert_eq!(written, format!(":{count}"));
        }

        // Without the primary's help, what it has not sent yet could be lost.
        if !mode.is_empty() {
            let waited = servers[primary].1.run("WAIT 1 5000");
            assert_eq!(waited, ":1", "round {round}");
        }

        // A replica knows that it holds the data a moment after its link is up.
        let ask = format!("CLUSTER FAILOVER{mode}");
        servers[replica].1.until(&ask, |reply| reply == "+OK");

        for _ in 0..200 {
            let reply = servers[primary].1.run("INCR foo");

            if reply.starts_with("-MOVED") {
                break;
            }

            // Only the graceful way promises that each of these is kept.
            if mode.is_empty() {
                count += 1;
                assert_eq!(reply, format!(":{count}"));
            }

            std::thread::sleep(Duration::from_millis(10));
        }

        servers[replica]
            .1
            .until("INFO replication", |i| i.contains("role:master"));
        let moved = format!("-MOVED 12182 {}", at[replica]);
        servers[primary].1.until("GET foo", |reply| reply == moved);

        if mode.is_empty() {
            let kept = servers[replica].1.run("GET foo");
            assert_eq!(kept, count.to_string(), "round {round}");
        }

        count += 1;
        let reply = servers[replica].1.run("INCR foo");

        if mode.is_empty() {
            assert_eq!(reply, format!(":{count}"));
        }

        primary = replica;
    }
}

#[test]
fn a_spare_replica_moves_to_a_primary_left_with_none() {
    let dir = temp("cluster-spare-replica");
    let quick = ["--cluster-node-timeout", "1000"];
    let at: Vec<String> = (0..6).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..6)
        .map(|n| member_with(&dir, n, Some(&at[n]), &quick))
        .collect();
    let ranges = ["0 5460", "5461 10922", "10923 16383"];

    for (n, (_, client)) in servers.iter_mut().take(3).enumerate() {
        let added = client.run(&format!("CLUSTER ADDSLOTSRANGE {}", ranges[n]));
        assert_eq!(added, "+OK");
        let epoch = format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1);
        assert_eq!(client.run(&epoch), "+OK");
    }

    for other in &at[1..] {
        let (ip, port) = other.rsplit_once(':').unwrap();
        let met = servers[0].1.run(&format!("CLUSTER MEET {ip} {port}"));
        assert_eq!(met, "+OK");
    }

    for (_, client) in &mut servers {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:6")
        });
    }

    // The third has two replicas, the second one.
    let second = servers[1].1.run("CLUSTER MYID");
    let third = servers[2].1.run("CLUSTER MYID");

    for (replica, primary) in [(3, &third), (4, &third), (5, &second)] {
        let replicate = format!("CLUSTER REPLICATE {primary}");
        assert_eq!(servers[replica].1.run(&replicate), "+OK");
        servers[replica]
            .1
            .until("INFO replication", |i| i.contains("master_link_status:up"));
    }

    // Whoever may move has to have heard who copies whom.
    for n in [0, 3, 4] {
        servers[n].1.until("CLUSTER NODES", |nodes| {
            nodes.matches(&format!("slave {third}")).count() == 2
                && nodes.contains(&format!("slave {second}"))
        });
    }

    drop(servers.pop());

    // One of the third's goes to the second, and copies it.
    let started = Instant::now();
    let moved = loop {
        let is_of = |n: usize, id: &str, servers: &mut Vec<(Server, Client)>| {
            let nodes = servers[n].1.run("CLUSTER NODES");
            nodes
                .lines()
                .any(|l| l.contains("myself") && l.contains(&format!("slave {id}")))
        };

        if let Some(n) = [3, 4]
            .into_iter()
            .find(|&n| is_of(n, &second, &mut servers))
        {
            break n;
        }

        assert!(started.elapsed() < Duration::from_secs(20), "none moved");
        std::thread::sleep(Duration::from_millis(100));
    };

    let follows = format!("master_port:{}", at[1].rsplit_once(':').unwrap().1);
    servers[moved].1.until("INFO replication", |i| {
        i.contains(&follows) && i.contains("master_link_status:up")
    });
    // The other stays.
    let stayed = servers[7 - moved].1.run("CLUSTER NODES");
    let mine = stayed.lines().find(|l| l.contains("myself")).unwrap();
    assert!(mine.contains(&format!("slave {third}")), "{mine}");
}

/// Waits for one that was taking slots to be done with a move that failed, as
/// it refuses another until then. `DBSIZE` does not tell, leaving out what is
/// still on its way.
fn wait_until_not_receiving(client: &mut Client) {
    client.until("CLUSTER GETSLOTMIGRATIONS", |r| !r.contains("receiving"));
}

#[test]
fn slots_are_handed_over_in_one_step() {
    let dir = temp("cluster-migrate-slots");
    let at: Vec<String> = (0..4).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..4).map(|n| member(&dir, n, Some(&at[n]))).collect();
    let ranges = ["0 5460", "5461 10922", "10923 16383"];

    for (n, (_, client)) in servers.iter_mut().take(3).enumerate() {
        let added = client.run(&format!("CLUSTER ADDSLOTSRANGE {}", ranges[n]));
        assert_eq!(added, "+OK");
        let epoch = format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1);
        assert_eq!(client.run(&epoch), "+OK");
    }

    for other in &at[1..] {
        let (ip, port) = other.rsplit_once(':').unwrap();
        let met = servers[0].1.run(&format!("CLUSTER MEET {ip} {port}"));
        assert_eq!(met, "+OK");
    }

    for (_, client) in &mut servers {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:4")
        });
    }

    // The fourth copies the second, which takes the slots.
    let second = servers[1].1.run("CLUSTER MYID");
    let replicate = format!("CLUSTER REPLICATE {second}");
    assert_eq!(servers[3].1.run(&replicate), "+OK");
    servers[3]
        .1
        .until("INFO replication", |i| i.contains("master_link_status:up"));

    // `{foo}` is in slot 12182, the third's. There is enough to take a while.
    let big = "v".repeat(1000);

    for n in 0..2000 {
        let set = format!("SET {{foo}}:{n} {big}{n}");
        assert_eq!(servers[2].1.run(&set), "+OK");
    }

    for command in [
        "HSET {foo}:hash a 1 b 2",
        "RPUSH {foo}:list x y z",
        "SADD {foo}:set m n",
        "ZADD {foo}:zset 1 one 2 two",
        "XADD {foo}:stream 1-1 f v",
        "XGROUP CREATE {foo}:stream g 0",
        "XREADGROUP GROUP g c STREAMS {foo}:stream >",
        "SET {foo}:brief soon PX 600000",
    ] {
        let reply = servers[2].1.run(command);
        assert!(!reply.starts_with('-'), "{command}: {reply}");
    }

    let third = servers[2].1.run("CLUSTER MYID");
    let go = format!("CLUSTER MIGRATESLOTS SLOTSRANGE 12182 12182 NODE {second}");
    assert!(servers[0].1.run(&go).contains("is not served by this node"));

    // One that cannot take them leaves them where they are.
    assert_eq!(servers[1].1.run("CONFIG SET maxmemory 1mb"), "+OK");
    assert_eq!(servers[2].1.run(&go), "+OK");
    servers[2].1.until("CLUSTER GETSLOTMIGRATIONS", |r| {
        r.contains("failed") && r.contains("OOM")
    });
    assert_eq!(servers[1].1.run("CONFIG SET maxmemory 0"), "+OK");
    wait_until_not_receiving(&mut servers[1].1);
    assert_eq!(servers[1].1.run("DBSIZE"), ":0");
    assert_eq!(servers[2].1.run("DBSIZE"), ":2006");

    // One that is called off leaves them where they are, too.
    assert_eq!(servers[2].1.run("MULTI"), "+OK");
    assert_eq!(servers[2].1.run(&go), "+QUEUED");
    let cancel = servers[2].1.run("CLUSTER CANCELSLOTMIGRATIONS");
    assert_eq!(cancel, "+QUEUED");
    assert_eq!(servers[2].1.run("EXEC"), "[+OK +OK]");
    wait_until_not_receiving(&mut servers[1].1);
    assert_eq!(servers[1].1.run("DBSIZE"), ":0");
    assert_eq!(servers[2].1.run("DBSIZE"), ":2006");

    // Writes go on while the slot moves.
    assert_eq!(servers[2].1.run(&go), "+OK");
    let mut count = 0;

    loop {
        let reply = servers[2].1.run("INCR {foo}:count");

        if reply.starts_with("-MOVED") {
            break;
        }

        count += 1;
        assert_eq!(reply, format!(":{count}"));
        let added = servers[2].1.run(&format!("RPUSH {{foo}}:grows {count}"));

        if added.starts_with("-MOVED") {
            break;
        }

        assert_eq!(added, format!(":{count}"));
        assert!(count < 100_000, "it never moved");
    }

    let moved = format!("-MOVED 12182 {}", at[1]);
    assert_eq!(servers[2].1.run("GET {foo}:1"), moved);
    assert_eq!(servers[2].1.run("DBSIZE"), ":0");
    let target = &mut servers[1].1;
    assert_eq!(target.run("GET {foo}:count"), count.to_string());
    let grown = target.run("LLEN {foo}:grows");
    assert!(
        grown == format!(":{count}") || grown == format!(":{}", count - 1),
        "{grown} of {count}"
    );
    assert_eq!(target.run("DBSIZE"), ":2008");
    assert_eq!(target.run("GET {foo}:1999"), format!("{big}1999"));
    assert_eq!(target.run("HGET {foo}:hash b"), "2");
    assert_eq!(target.run("LINDEX {foo}:list 2"), "z");
    assert_eq!(target.run("SCARD {foo}:set"), ":2");
    assert_eq!(target.run("ZSCORE {foo}:zset two"), "2");
    assert_eq!(target.run("XLEN {foo}:stream"), ":1");
    assert_eq!(target.run("XACK {foo}:stream g 1-1"), ":1");
    assert!(target.run("PTTL {foo}:brief").starts_with(":5"));

    // Its replica has them too, and the others learn whose they are.
    servers[3].1.until("DBSIZE", |n| n == ":2008");
    servers[0].1.until("GET {foo}:1", |r| r == moved);
    let went = servers[2].1.run("CLUSTER GETSLOTMIGRATIONS");
    assert!(
        went.contains("success") && went.contains("12182-12182"),
        "{went}"
    );

    // And back again.
    let back = format!("CLUSTER MIGRATESLOTS SLOTSRANGE 12182 12182 NODE {third}");
    assert_eq!(servers[1].1.run(&back), "+OK");
    servers[2]
        .1
        .until("GET {foo}:count", |r| r == count.to_string());
    servers[1].1.until("DBSIZE", |n| n == ":0");
    assert_eq!(servers[2].1.run("DBSIZE"), ":2008");
}

#[test]
fn emptying_a_server_does_not_empty_the_one_its_slots_go_to() {
    let dir = temp("cluster-migrate-flush");
    let at: Vec<String> = (0..2).map(|_| common::free_addr().to_string()).collect();
    let mut servers: Vec<_> = (0..2).map(|n| member(&dir, n, Some(&at[n]))).collect();
    let ranges = ["0 8191", "8192 16383"];

    for (n, (_, client)) in servers.iter_mut().enumerate() {
        let added = client.run(&format!("CLUSTER ADDSLOTSRANGE {}", ranges[n]));
        assert_eq!(added, "+OK");
        let epoch = format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1);
        assert_eq!(client.run(&epoch), "+OK");
    }

    let (ip, port) = at[1].rsplit_once(':').unwrap();
    let met = servers[0].1.run(&format!("CLUSTER MEET {ip} {port}"));
    assert_eq!(met, "+OK");

    for (_, client) in &mut servers {
        client.until("CLUSTER INFO", |info| info.contains("cluster_state:ok"));
    }

    // `{bar}` is in slot 5061, the first's. `{foo}` and `{a}` are in 12182 and
    // 15495, the second's, and each is too much to be sent with the other: the
    // sender still takes writes between the two.
    assert_eq!(servers[0].1.run("SET {bar}:kept 1"), "+OK");
    let big = "v".repeat(300_000);

    for key in ["{foo}:moving", "{a}:moving"] {
        assert_eq!(servers[1].1.run(&format!("SET {key} {big}")), "+OK");
    }
    let first = servers[0].1.run("CLUSTER MYID");

    // What is sent waits there, so the move is under way when the sender empties.
    assert_eq!(servers[0].1.run("CLIENT PAUSE 60000 WRITE"), "+OK");
    let slots = "SLOTSRANGE 12182 12182 15495 15495";
    let go = format!("CLUSTER MIGRATESLOTS {slots} NODE {first}");
    assert_eq!(servers[1].1.run(&go), "+OK");
    servers[0]
        .1
        .until("CLUSTER GETSLOTMIGRATIONS", |r| r.contains("receiving"));
    // What is arriving is not its own yet.
    assert_eq!(servers[0].1.run("DBSIZE"), ":1");
    assert_eq!(servers[0].1.run("KEYS *"), "[{bar}:kept]");
    assert_eq!(servers[0].1.run("SCAN 0 COUNT 100"), "[0 [{bar}:kept]]");
    assert_eq!(servers[0].1.run("RANDOMKEY"), "{bar}:kept");
    assert_eq!(servers[1].1.run("FLUSHALL"), "+OK");
    assert_eq!(servers[0].1.run("CLIENT UNPAUSE"), "+OK");
    servers[1]
        .1
        .until("CLUSTER GETSLOTMIGRATIONS", |r| r.contains("emptied"));
    servers[0].1.until("DBSIZE", |n| n == ":1");
    assert_eq!(servers[0].1.run("GET {bar}:kept"), "1");
}
