//! What takes long of `MD.*` runs on threads of its own, and nothing else may look
//! different.

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use common::Client;
use mq_kv::server::Config;
use proptest::prelude::*;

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

/// Long enough to be parsed on a thread, and to take a while.
fn long() -> String {
    "## A\n\nSome *text*.\n\n".repeat(20_000)
}

#[test]
fn others_are_served_while_a_document_is_parsed() {
    let addr = server();
    let (mut writer, mut other) = (Client::new(addr), Client::new(addr));
    writer.send_args(&["MD.SET", "long", &long()]);
    other.until("INFO clients", |info| info.contains("blocked_clients:1"));
    // Nothing is there before all of it is.
    assert_eq!(other.run("EXISTS long"), ":0");
    assert_eq!(writer.read(), "+OK");
    assert_eq!(other.run("EXISTS long"), ":1");
    let stats = other.run("INFO commandstats");
    let line = stats.lines().find(|l| l.starts_with("cmdstat_md.set:"));
    assert!(line.unwrap().contains("calls=2,"), "{line:?}");
}

#[test]
fn what_follows_a_long_document_sees_it() {
    let addr = server();
    let mut client = Client::new(addr);
    client.send_args(&["MD.SET", "long", &long()]);
    client.send_args(&["MD.APPEND", "long", "Log", "- one"]);
    client.send_args(&["MD.APPEND", "long", "Log", "- two"]);
    client.send_args(&["MD.SECTION", "long", "Log"]);
    client.send_args(&["SET", "long", "x", "NX"]);
    assert_eq!(client.read(), "+OK");
    assert!(client.read().starts_with(':'));
    assert!(client.read().starts_with(':'));
    assert_eq!(client.read(), "## Log\n\n- one\n- two");
    assert_eq!(client.read(), "$-1");
}

#[test]
fn no_addition_is_lost_when_many_come_at_once() {
    let addr = server();
    let mut clients: Vec<_> = (0..6).map(|_| Client::new(addr)).collect();
    clients[0].send_args(&["MD.SET", "long", &"text\n\n".repeat(4000)]);
    assert_eq!(clients[0].read(), "+OK");

    for (number, client) in clients.iter_mut().enumerate() {
        for turn in 0..3 {
            client.send_args(&["MD.APPEND", "long", "Log", &format!("- {number}.{turn}")]);
        }
    }

    for client in &mut clients {
        for _ in 0..3 {
            assert!(client.read().starts_with(':'));
        }
    }

    clients[0].send_args(&["MD.SECTION", "long", "Log"]);
    let log = clients[0].read();

    for number in 0..6 {
        for turn in 0..3 {
            assert!(log.contains(&format!("- {number}.{turn}")), "{log}");
        }
    }
}

#[test]
fn a_document_is_not_stored_during_a_pause() {
    let addr = server();
    let (mut writer, mut other) = (Client::new(addr), Client::new(addr));
    writer.send_args(&["MD.SET", "long", &long()]);
    other.until("INFO clients", |info| info.contains("blocked_clients:1"));
    assert_eq!(other.run("CLIENT PAUSE 60000 WRITE"), "+OK");
    let before = other.run("EXISTS long");
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(other.run("EXISTS long"), before);
    assert_eq!(other.run("CLIENT UNPAUSE"), "+OK");
    assert_eq!(writer.read(), "+OK");
    assert_eq!(other.run("EXISTS long"), ":1");
}

#[test]
fn a_long_document_is_logged_and_comes_back() {
    let dir = common::temp("long-document");
    let log = dir.join("data.aof");
    let args = ["--aof", log.to_str().unwrap(), "--appendfsync", "always"];
    let (mut child, mut client) = common::program(&args);
    client.send_args(&["MD.SET", "long", &long()]);
    assert_eq!(client.read(), "+OK");
    client.send_args(&["MD.APPEND", "long", "Log", "- one"]);
    let length = client.read();
    child.kill().unwrap();
    child.wait().unwrap();

    let (mut child, mut client) = common::program(&args);
    client.send_args(&["MD.GET", "long"]);
    assert_eq!(format!(":{}", client.read().len()), length);
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_long_document_is_announced_once() {
    let addr = server();
    let (mut writer, mut listener) = (Client::new(addr), Client::new(addr));
    assert_eq!(writer.run("CONFIG SET notify-keyspace-events KEA"), "+OK");
    listener.run("SUBSCRIBE __keyspace@0__:long");
    writer.send_args(&["MD.SET", "long", &long()]);
    assert_eq!(writer.read(), "+OK");
    assert_eq!(writer.run("DEL long"), ":1");
    assert!(listener.read().contains("md.set"));
    assert!(listener.read().contains("del"));
}

#[test]
fn a_user_who_lost_the_right_meanwhile_stores_nothing() {
    let addr = server();
    let (mut writer, mut other) = (Client::new(addr), Client::new(addr));
    assert_eq!(other.run("ACL SETUSER w on nopass +@all ~*"), "+OK");
    assert_eq!(writer.run("AUTH w x"), "+OK");
    writer.send_args(&["MD.SET", "long", &long()]);
    other.until("INFO clients", |info| info.contains("blocked_clients:1"));
    assert_eq!(other.run("CLIENT PAUSE 60000 WRITE"), "+OK");
    assert_eq!(other.run("ACL SETUSER w resetkeys"), "+OK");
    assert_eq!(other.run("CLIENT UNPAUSE"), "+OK");
    assert!(writer.read().starts_with("-NOPERM"));
    assert_eq!(other.run("EXISTS long"), ":0");
}

/// Commands on the document `key`, some of them long enough for a thread.
fn changes() -> impl Strategy<Value = Vec<Vec<String>>> {
    let names = || prop::sample::select(vec!["A", "B", "Log"]);
    let text = "[a-z]{1,8}";
    let set = (names(), text, prop::sample::select(vec![1, 3000])).prop_map(|(name, text, n)| {
        let body = format!("{text}\n\n").repeat(n);
        vec!["MD.SET".into(), format!("# {name}\n\n{body}## B\n")]
    });
    let append = (names(), text)
        .prop_map(|(name, text)| vec!["MD.APPEND".into(), name.into(), format!("- {text}")]);
    let query = prop::sample::select(vec![".h", ".list", "("])
        .prop_map(|program| vec!["MD.QUERY".into(), program.into()]);
    prop::collection::vec(prop_oneof![2 => set, 4 => append, 2 => query], 1..8)
}

#[test]
fn on_a_thread_or_in_a_transaction_the_same_comes_of_it() {
    let addr = server();
    let client = std::cell::RefCell::new(Client::new(addr));
    let config = ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::with_cases(32)
    };

    proptest!(config, |(changes in changes())| {
        let mut client = client.borrow_mut();
        prop_assert!(client.run("DEL thread place").starts_with(':'));
        let on = |change: &[String], key: &str| {
            let (name, rest) = change.split_first().unwrap();
            let args = [&[name.clone(), key.into()], rest].concat();
            args.iter().map(|a| a.as_bytes().to_vec()).collect::<Vec<_>>()
        };

        // All at once, as what comes after one that waits must wait, too.
        let mut sent = Vec::new();

        for change in &changes {
            mq_kv::resp::encode_command(&on(change, "thread"), &mut sent);
        }

        client.write(&sent);
        let on_threads: Vec<_> = changes.iter().map(|_| client.read()).collect();
        let mut in_place = Vec::new();

        for change in &changes {
            let mut sent = Vec::new();
            mq_kv::resp::encode_command(&[b"MULTI".to_vec()], &mut sent);
            mq_kv::resp::encode_command(&on(change, "place"), &mut sent);
            mq_kv::resp::encode_command(&[b"EXEC".to_vec()], &mut sent);
            client.write(&sent);
            prop_assert_eq!(client.read(), "+OK");
            prop_assert_eq!(client.read(), "+QUEUED");
            let reply = client.read();
            in_place.push(reply[1..reply.len() - 1].to_string());
        }

        prop_assert_eq!(on_threads, in_place);
        prop_assert!(client.run("MD.GET thread") == client.run("MD.GET place"));
        prop_assert_eq!(client.run("MD.TOC thread"), client.run("MD.TOC place"));
    });
}
