//! What changing users does to connections already open.

mod common;

use common::{Client, start, temp};
use mq_kv::server::Config;

fn with_password(file: std::path::PathBuf) -> std::net::SocketAddr {
    start(move || Config {
        password: Some("root".into()),
        acl_file: Some(file),
        ..Config::default()
    })
}

#[test]
fn loading_a_file_without_default_keeps_the_password() {
    let file = temp("acl-load").join("users.acl");
    std::fs::write(&file, "user bot on >pw ~bot:* +@read\n").unwrap();
    let addr = with_password(file);

    let mut admin = Client::new(addr);
    assert_eq!(admin.run("AUTH root"), "+OK");
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    assert!(Client::new(addr).run("GET a").starts_with("-NOAUTH"));

    // The same for a password set while running.
    assert_eq!(admin.run("CONFIG SET requirepass other"), "+OK");
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    let mut client = Client::new(addr);
    assert!(client.run("GET a").starts_with("-NOAUTH"));
    assert_eq!(client.run("AUTH other"), "+OK");
}

#[test]
fn those_who_may_no_longer_listen_are_closed() {
    let addr = with_password(temp("acl-revoke").join("users.acl"));
    let mut admin = Client::new(addr);
    admin.run("AUTH root");

    let rules = "on >pw &news.* +@pubsub +monitor";
    let listen = |admin: &mut Client, name: &str, command: &str| {
        admin.run(&format!("ACL SETUSER {name} {rules}"));
        let mut client = Client::new(addr);
        client.run(&format!("AUTH {name} pw"));
        client.run(command);
        client
    };

    let mut channel = listen(&mut admin, "a", "SUBSCRIBE news.x");
    let mut pattern = listen(&mut admin, "b", "PSUBSCRIBE news.*");
    let mut monitor = listen(&mut admin, "c", "MONITOR");
    let mut kept = listen(&mut admin, "d", "SUBSCRIBE news.x");

    admin.run("ACL SETUSER a resetchannels");
    admin.run("ACL SETUSER b off");
    admin.run("ACL SETUSER c -monitor");
    admin.run("ACL SETUSER d &more");

    assert!(channel.closed());
    assert!(pattern.closed());
    assert!(monitor.closed());
    admin.run("PUBLISH news.x hello");
    assert_eq!(kept.read(), "[message news.x hello]");
}
