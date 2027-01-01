//! The client against a server that speaks TLS only.

use std::thread;
use std::time::Duration;

use mq_kv::server::{self, Config, Store};
use mq_kv::transport::{tls_client_config, tls_config};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};

use super::client::{Client, Server, Value};

#[test]
fn a_connection_over_tls_is_kept_and_made_again() {
    let dir = std::env::temp_dir().join(format!("mq-kv-cli-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(params, ca_key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    std::fs::write(dir.join("cert.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();

    let config = Config {
        tls: Some(tls_config(&dir.join("cert.pem"), &dir.join("key.pem"), None).unwrap()),
        ..Config::default()
    };
    let listener = mio::net::TcpListener::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || server::run(listener, Store::new(config)));
    let tls = tls_client_config(&dir.join("ca.pem"), None).unwrap();
    let server = |name: &str| Server {
        addr: addr.clone(),
        socket: None,
        tls: Some((tls.clone(), Some(name.to_string()))),
        login: None,
        resp3: true,
        follow: false,
    };
    assert!(Client::connect(server("another.example")).is_err());
    let mut client = Client::connect(server("localhost")).unwrap();

    // What is queued is lost with the connection, so this one is kept.
    let status = |s: &str| Value::Status(s.into());
    assert_eq!(client.call(&["MULTI"]).unwrap(), status("OK"));
    thread::sleep(Duration::from_millis(100));
    assert_eq!(client.call(&["SET", "k", "v"]).unwrap(), status("QUEUED"));
    assert_eq!(
        client.call(&["EXEC"]).unwrap(),
        Value::Array(vec![status("OK")])
    );

    // A dropped one is made again, and asks for RESP3 again.
    let mut other = Client::connect(server("localhost")).unwrap();
    other.call(&["CLIENT", "KILL", "SKIPME", "yes"]).unwrap();
    thread::sleep(Duration::from_millis(100));
    client.call(&["SELECT", "0"]).unwrap();
    client.call(&["HSET", "h", "f", "v"]).unwrap();
    let bulk = |s: &str| Value::Bulk(s.as_bytes().to_vec());
    assert_eq!(
        client.call(&["HGETALL", "h"]).unwrap(),
        Value::Map(vec![(bulk("f"), bulk("v"))])
    );
    std::fs::remove_dir_all(dir).unwrap();
}
