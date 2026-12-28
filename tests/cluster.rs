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

/// A server of a cluster that asks for a password, on `port` or a free one.
fn member(dir: &std::path::Path, n: usize, at: Option<&str>) -> (std::process::Child, Client) {
    let file = dir.join(format!("{n}.conf"));
    let at = at.map_or_else(|| common::free_addr().to_string(), str::to_string);
    let child = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["--cluster-enabled", "yes", "--cluster-config-file"])
        .arg(file)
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
    (child, client)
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
    let (mut gone, _) = servers.pop().unwrap();
    gone.kill().unwrap();
    gone.wait().unwrap();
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

    for (mut server, _) in servers {
        server.kill().unwrap();
        server.wait().unwrap();
    }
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
