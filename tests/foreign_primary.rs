//! Following a primary of Valkey, played by the test.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

mod common;
#[path = "data/valkey_dump.rs"]
mod valkey_dump;
use common::program;

/// The next command the replica sends.
fn command(from: &mut BufReader<TcpStream>) -> String {
    let mut line = || {
        let mut line = String::new();
        assert!(from.read_line(&mut line).unwrap() > 0, "closed");
        line.trim_end().to_string()
    };
    let count: usize = line().strip_prefix('*').unwrap().parse().unwrap();
    let words: Vec<String> = (0..count)
        .map(|_| {
            line();
            line()
        })
        .collect();
    words.join(" ")
}

fn encoded(command: &str) -> String {
    let words: Vec<&str> = command.split(' ').collect();
    let mut out = format!("*{}\r\n", words.len());

    for word in words {
        out += &format!("${}\r\n{word}\r\n", word.len());
    }

    out
}

/// Plays the start of a replication, up to the data.
fn take_replica(listener: &TcpListener) -> (TcpStream, BufReader<TcpStream>) {
    let (mut out, _) = listener.accept().unwrap();
    let mut from = BufReader::new(out.try_clone().unwrap());

    assert!(command(&mut from).starts_with("SYNC "));
    out.write_all(b"-ERR wrong number of arguments for 'sync' command\r\n")
        .unwrap();
    assert!(command(&mut from).starts_with("REPLCONF listening-port "));
    out.write_all(b"+OK\r\n").unwrap();
    assert_eq!(command(&mut from), "REPLCONF capa psync2");
    out.write_all(b"+OK\r\n").unwrap();
    assert_eq!(command(&mut from), "PSYNC ? -1");
    out.write_all(b"+FULLRESYNC 0123456789012345678901234567890123456789 100\r\n\n")
        .unwrap();
    let dump = valkey_dump::dump();
    write!(out, "${}\r\n", dump.len()).unwrap();
    out.write_all(&dump).unwrap();
    assert_eq!(command(&mut from), "REPLCONF ACK 100");
    (out, from)
}

#[test]
fn a_primary_of_valkey_is_followed_until_it_cannot_be() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let primary = listener.local_addr().unwrap().port().to_string();
    let (mut server, mut client) = program(&["--replicaof", "127.0.0.1", &primary]);
    let (mut out, mut from) = take_replica(&listener);

    assert_eq!(client.run("GET s"), "hello");

    let stream: String = [
        "PING",
        "SELECT 3",
        "MULTI",
        "SET a 1",
        "INCR a",
        "EXEC",
        "SELECT 0",
        "SET b 2",
        "REPLCONF GETACK *",
    ]
    .map(encoded)
    .concat();
    // In two parts, as the network may bring it.
    let (first, rest) = stream.split_at(stream.len() / 2);
    out.write_all(first.as_bytes()).unwrap();
    out.write_all(rest.as_bytes()).unwrap();
    let end = format!("REPLCONF ACK {}", 100 + stream.len());

    while command(&mut from) != end {}

    assert_eq!(client.run("GET b"), "2");
    assert_eq!(client.run("SELECT 3"), "+OK");
    assert_eq!(client.run("GET a"), "2");
    let info = client.run("INFO replication");
    assert!(info.contains("master_link_status:up"), "{info}");
    let offset = format!("slave_repl_offset:{}\r\n", 100 + stream.len());
    assert!(info.contains(&offset), "{info}");

    let stream = [encoded("NOSUCHCOMMAND x"), encoded("SET after 1")].concat();
    out.write_all(stream.as_bytes()).unwrap();
    client.until("INFO replication", |info| {
        info.contains("master_link_status:down")
    });
    assert_eq!(client.run("GET after"), "$-1");
    // The link is closed, and no other is made.
    let mut left = Vec::new();
    let _ = from.read_to_end(&mut left);
    listener.set_nonblocking(true).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1500));
    assert!(listener.accept().is_err(), "it tried again");

    server.kill().unwrap();
    server.wait().unwrap();
}
