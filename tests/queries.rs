//! `MD.QUERY` runs on threads of its own, and nothing else may look different.

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use common::Client;
use mq_kv::server::Config;

/// Ends by the time limit of a query, a second.
const ENDLESS: &str = "while(true): 1;";

fn server() -> SocketAddr {
    let addr = common::start(Config::default);
    let mut client = Client::new(addr);
    client.send_args(&["MD.SET", "d", "# One\n\n## Two\n"]);
    assert_eq!(client.read(), "+OK");
    addr
}

fn encode(commands: &[&[&str]]) -> Vec<u8> {
    let mut out = Vec::new();

    for command in commands {
        let args: Vec<Vec<u8>> = command.iter().map(|a| a.as_bytes().to_vec()).collect();
        mq_kv::resp::encode_command(&args, &mut out);
    }

    out
}

#[test]
fn others_are_served_while_a_query_runs() {
    let addr = server();
    let (mut slow, mut other) = (Client::new(addr), Client::new(addr));
    slow.send_args(&["MD.QUERY", "d", ENDLESS]);
    other.until("INFO clients", |info| info.contains("blocked_clients:1"));
    let began = Instant::now();
    assert_eq!(other.run("PING"), "+PONG");
    assert!(began.elapsed() < Duration::from_millis(50));
    assert!(slow.read().starts_with("-ERR query:"));
    other.until("INFO clients", |info| info.contains("blocked_clients:0"));
}

#[test]
fn replies_come_in_the_order_of_the_commands() {
    let addr = server();
    let mut client = Client::new(addr);

    for turn in 0..50 {
        client.send_args(&["MD.QUERY", "d", ".h1"]);
        client.send(&format!("ECHO {turn}"));
        client.send_args(&["MD.QUERY", "d", ".h2"]);
        client.send_args(&["MD.QUERY", "none", ".h2"]);
    }

    for turn in 0..50 {
        assert_eq!(client.read(), "[# One]");
        assert_eq!(client.read(), turn.to_string());
        assert_eq!(client.read(), "[## Two]");
        assert_eq!(client.read(), "[]");
    }
}

#[test]
fn a_query_reads_the_document_as_it_was() {
    let addr = server();
    let (mut reader, mut writer) = (Client::new(addr), Client::new(addr));
    let long = "## A\n\ntext\n\n".repeat(20_000);
    writer.send_args(&["MD.SET", "long", &long]);
    assert_eq!(writer.read(), "+OK");
    reader.send_args(&["MD.QUERY", "long", ".h"]);
    writer.until("INFO clients", |info| info.contains("blocked_clients:1"));
    assert_eq!(writer.run("DEL long"), ":1");
    assert_eq!(reader.read().matches("## A").count(), 20_000);
}

#[test]
fn a_client_that_has_sent_all_still_gets_its_replies() {
    let addr = server();
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let sent = encode(&[
        &["MD.QUERY", "d", ENDLESS],
        &["MD.QUERY", "d", ".h1"],
        &["ECHO", "last"],
    ]);
    stream.write_all(&sent).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut got = String::new();
    // Closed by the server once all is answered.
    stream.read_to_string(&mut got).unwrap();
    assert!(got.starts_with("-ERR query:"), "{got}");
    assert!(
        got.ends_with("*1\r\n$5\r\n# One\r\n$4\r\nlast\r\n"),
        "{got}"
    );
}

#[test]
fn clients_may_leave_while_their_queries_run() {
    let addr = server();

    for _ in 0..4 {
        Client::new(addr).send_args(&["MD.QUERY", "d", ENDLESS]);
    }

    let mut client = Client::new(addr);
    client.until("INFO clients", |info| info.contains("blocked_clients:0"));
    client.send_args(&["MD.QUERY", "d", ".h1"]);
    assert_eq!(client.read(), "[# One]");
}

#[test]
fn a_transaction_and_a_script_run_their_queries_themselves() {
    let addr = server();
    let mut client = Client::new(addr);
    assert_eq!(client.run("MULTI"), "+OK");
    client.send_args(&["MD.QUERY", "d", ".h1"]);
    assert_eq!(client.read(), "+QUEUED");
    client.send_args(&["MD.SET", "d", "# New"]);
    assert_eq!(client.read(), "+QUEUED");
    client.send_args(&["MD.QUERY", "d", ".h1"]);
    assert_eq!(client.read(), "+QUEUED");
    assert_eq!(client.run("EXEC"), "[[# One] +OK [# New]]");
    client.send_args(&["MQ.EVAL", r#"kv_call("MD.QUERY", ["d", ".h1"])"#, "1", "d"]);
    assert_eq!(client.read(), "[# New]");
}

#[test]
fn a_query_is_counted_once_and_is_not_unblocked() {
    let addr = server();
    let (mut slow, mut other) = (Client::new(addr), Client::new(addr));
    assert_eq!(other.run("CONFIG SET slowlog-log-slower-than 50000"), "+OK");
    let id = slow.run("CLIENT ID");
    slow.send_args(&["MD.QUERY", "d", ENDLESS]);
    other.until("INFO clients", |info| info.contains("blocked_clients:1"));
    assert_eq!(other.run(&format!("CLIENT UNBLOCK {}", &id[1..])), ":0");
    assert!(slow.read().starts_with("-ERR query:"));
    let stats = other.run("INFO commandstats");
    let line = stats.lines().find(|l| l.starts_with("cmdstat_md.query:"));
    let line = line.expect("it is counted");
    assert!(line.contains("calls=1,"), "{line}");
    assert!(line.contains("failed_calls=1"), "{line}");
    assert_eq!(other.run("SLOWLOG LEN"), ":1");
}
