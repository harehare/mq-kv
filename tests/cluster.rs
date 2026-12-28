//! Cluster mode, as a client of it sees it.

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
