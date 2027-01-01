//! `mq-kv cli` run as a program.

#![cfg(feature = "cli")]

mod common;

use std::io::Write;
use std::process::{Command, Stdio};

use common::{program, serve, temp};
use mq_kv::server::{Config, Store};
use mq_kv::slot::Slot;
use mq_kv::transport::tls_config;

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

    // A slot of the first node on its way to the second: `ASK`, for the keys
    // that are not at the first any more.
    let slot = Slot::of(b"bar").get();
    assert!(slot <= 8191);
    assert_eq!(
        cli(&["-c", "SET", "{bar}moved", "1"]),
        (true, "OK\n".into())
    );
    let ids: Vec<String> = nodes
        .iter_mut()
        .map(|(_, client)| client.run("CLUSTER MYID"))
        .collect();
    let importing = format!("CLUSTER SETSLOT {slot} IMPORTING {}", ids[0]);
    assert_eq!(nodes[1].1.run(&importing), "+OK");
    let migrating = format!("CLUSTER SETSLOT {slot} MIGRATING {}", ids[1]);
    assert_eq!(nodes[0].1.run(&migrating), "+OK");
    let migrate = format!("MIGRATE 127.0.0.1 {} {{bar}}moved 0 5000", ports[1]);
    assert_eq!(nodes[0].1.run(&migrate), "+OK");

    let (ok, told) = cli(&["GET", "{bar}moved"]);
    assert!(!ok && told.starts_with("ASK"), "{told}");
    assert_eq!(cli(&["-c", "GET", "{bar}moved"]), (true, "1\n".into()));
    assert_eq!(cli(&["-c", "SET", "{bar}new", "2"]), (true, "OK\n".into()));

    // Asked for once: the command after it goes to the first node again.
    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["cli", "-c", "-p", &ports[0]])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = b"GET {bar}new\nCLUSTER MYID\n";
    child.stdin.take().unwrap().write_all(lines).unwrap();
    let out = child.wait_with_output().unwrap();
    let told = String::from_utf8(out.stdout).unwrap();
    assert_eq!(told, format!("2\n{}\n", ids[0]));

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

#[test]
fn tls_trusts_the_system_without_a_cacert() {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};

    let dir = temp("cli-system-roots");
    std::fs::create_dir_all(&dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(params, ca_key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".to_string()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    std::fs::write(dir.join("cert.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();
    let tls = tls_config(&dir.join("cert.pem"), &dir.join("key.pem"), None).unwrap();
    let port = serve(move || {
        Store::new(Config {
            tls: Some(tls),
            ..Config::default()
        })
    });
    let port = port.port().to_string();
    let cli = |roots: Option<&std::path::Path>| {
        let mut cli = Command::new(env!("CARGO_BIN_EXE_mq-kv"));
        cli.args(["cli", "--tls", "-p", &port, "PING"]);

        if let Some(roots) = roots {
            cli.env("SSL_CERT_FILE", roots);
        }

        cli.output().unwrap()
    };
    // Where the system keeps its authorities is told by this.
    let out = cli(Some(&dir.join("ca.pem")));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "PONG\n");
    // Nobody that the system trusts signed it.
    assert!(!cli(None).status.success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn a_socket_file_is_served_and_taken_away_on_stopping() {
    use std::os::unix::fs::PermissionsExt;

    // Short: the path of a socket has a length limit of about 100 bytes.
    let dir = common::temp("sock");
    let path = dir.join("s");
    let path_str = path.to_str().unwrap();
    let extra = ["--unixsocket", path_str, "--unixsocketperm", "700"];
    let (mut server, mut tcp) = common::program(&extra);

    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);

    let cli = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_mq-kv"))
            .args(["cli", "-s", path_str])
            .args(args)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim_end().to_string()
    };
    assert_eq!(cli(&["SET", "k", "v"]), "OK");
    assert_eq!(tcp.run("GET k"), "v");
    let info = cli(&["CLIENT", "INFO"]);
    assert!(info.contains(&format!("addr={path_str}:0")), "{info}");

    // The one that answers there keeps it.
    let second = std::process::Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["--port", "0", "--unixsocket", path_str])
        .output()
        .unwrap();
    assert!(!second.status.success());
    assert!(path.exists());

    tcp.send("SHUTDOWN");
    assert!(server.wait().unwrap().success());
    assert!(!path.exists());

    // Nor is a file of another kind written over.
    std::fs::write(&path, "kept").unwrap();
    let refused = std::process::Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["--port", "0", "--unixsocket", path_str])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert_eq!(std::fs::read(&path).unwrap(), b"kept");
    std::fs::remove_dir_all(dir).unwrap();
}
