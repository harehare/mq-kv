//! `mq-kv cli` run as a program.

#![cfg(feature = "cli")]

mod common;

use std::io::Write;
use std::process::{Command, Stdio};

use common::{program, serve, temp};
use mq_kv::server::{Config, Store};
use mq_kv::slot::Slot;

#[test]
fn a_cluster_is_followed_with_c() {
    let mut nodes: Vec<_> = (0..2)
        .map(|n| {
            let file = temp(&format!("cli-cluster-{n}")).join("nodes.conf");
            let args = ["--cluster-enabled", "yes", "--cluster-config-file"];
            program(&[&args[..], &[file.to_str().unwrap()]].concat())
        })
        .collect();
    let ports: Vec<String> = nodes
        .iter_mut()
        .map(|(_, client)| {
            let info = client.run("CLUSTER NODES");
            let addr = info.split_whitespace().nth(1).unwrap();
            let addr = addr.split('@').next().unwrap();
            addr.rsplit_once(':').unwrap().1.to_string()
        })
        .collect();

    for (n, range) in ["0 8191", "8192 16383"].iter().enumerate() {
        let client = &mut nodes[n].1;
        assert_eq!(
            client.run(&format!("CLUSTER SET-CONFIG-EPOCH {}", n + 1)),
            "+OK"
        );
        assert_eq!(client.run(&format!("CLUSTER ADDSLOTSRANGE {range}")), "+OK");
    }

    let met = format!("CLUSTER MEET 127.0.0.1 {}", ports[1]);
    assert_eq!(nodes[0].1.run(&met), "+OK");

    for (_, client) in &mut nodes {
        client.until("CLUSTER INFO", |info| {
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:2")
        });
    }

    // A key of the second node, asked of the first.
    assert!(Slot::of(b"foo").get() > 8191);
    let cli = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .args(["cli", "-p", &ports[0]])
            .args(args)
            .output()
            .unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        (out.status.success(), text)
    };
    let (ok, told) = cli(&["SET", "foo", "1"]);
    assert!(!ok && told.starts_with("MOVED"), "{told}");
    assert_eq!(cli(&["-c", "SET", "foo", "1"]), (true, "OK\n".into()));
    assert_eq!(cli(&["-c", "GET", "foo"]), (true, "1\n".into()));

    for (mut server, _) in nodes {
        server.kill().unwrap();
        server.wait().unwrap();
    }
}

#[test]
fn values_need_not_be_text() {
    let port = serve(|| Store::new(Config::default())).port().to_string();
    let cli = |args: &[&str], input: &[u8]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .args(["cli", "-p", &port])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{args:?}");
        out.stdout
    };
    let value = b"\x00\xff\r\n\"# not text";
    assert_eq!(cli(&["-x", "SET", "k"], value), b"OK\n");
    assert_eq!(cli(&["GET", "k"], b""), [&value[..], b"\n"].concat());
    // Escapes in what is piped in.
    assert_eq!(cli(&[], br#"SET b "\xff\x00""#), b"OK\n");
    assert_eq!(cli(&["GET", "b"], b""), b"\xff\x00\n");
}
