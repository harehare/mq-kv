//! Arguments too long to go through the input buffer, which are read by
//! themselves.

mod common;

use std::time::Duration;

use common::{Client, start};
use mq_kv::server::Config;

fn command(args: &[&[u8]]) -> Vec<u8> {
    let args: Vec<Vec<u8>> = args.iter().map(|a| a.to_vec()).collect();
    let mut out = Vec::new();
    mq_kv::resp::encode_command(&args, &mut out);
    out
}

/// Bytes that show it if any are lost, repeated or out of order.
fn value(len: usize, seed: u8) -> String {
    (0..len)
        .map(|i| char::from(b'a' + (i % 23 + usize::from(seed)) as u8 % 26))
        .collect()
}

#[test]
fn long_arguments_arrive_whole_wherever_they_are() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    let (a, b) = (value(70_000, 1), value(3_000_000, 2));

    // Several in one command, short ones between them, and commands after it.
    let mut pipeline = command(&[b"MSET", b"a", a.as_bytes(), b"s", b"x", b"b", b.as_bytes()]);
    pipeline.extend(command(&[b"SET", b"c", a.as_bytes(), b"EX", b"100"]));
    pipeline.extend(command(&[b"STRLEN", b"c"]));
    client.write(&pipeline);
    assert_eq!(client.read(), "+OK");
    assert_eq!(client.read(), "+OK");
    assert_eq!(client.read(), ":70000");
    assert_eq!(client.run("GET s"), "x");
    assert_eq!(client.run("TTL c"), ":100");

    for (key, want) in [("a", &a), ("b", &b), ("c", &a)] {
        client.send(&format!("GET {key}"));
        assert_eq!(
            client.read_bytes().as_deref(),
            Some(want.as_bytes()),
            "{key}"
        );
    }
}

#[test]
fn a_long_argument_may_come_in_any_parts() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    let long = value(100_000, 3);
    let bytes = command(&[b"SET", b"k", long.as_bytes(), b"EX", b"100"]);
    let end = bytes.len();

    // Cut in the header, in the value, in its line break and after it.
    let value_end = end - b"$2\r\nEX\r\n$3\r\n100\r\n".len();
    let cuts = [15, 25, 70_000, value_end - 1, value_end + 2, end];
    let mut from = 0;

    for cut in cuts {
        client.write(&bytes[from..cut]);
        std::thread::sleep(Duration::from_millis(20));
        from = cut;
    }

    assert_eq!(client.read(), "+OK");
    client.send("GET k");
    assert_eq!(client.read_bytes().as_deref(), Some(long.as_bytes()));
}

#[test]
fn a_long_argument_waits_for_the_end_of_a_pause() {
    let addr = start(Config::default);
    let (mut admin, mut client) = (Client::new(addr), Client::new(addr));
    let long = value(200_000, 4);
    assert_eq!(admin.run("CLIENT PAUSE 60000 WRITE"), "+OK");
    client.send_args(&["SET", "k", &long]);
    client.send("STRLEN k");
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(admin.run("EXISTS k"), ":0");
    assert_eq!(admin.run("CLIENT UNPAUSE"), "+OK");
    assert_eq!(client.read(), "+OK");
    assert_eq!(client.read(), ":200000");
}

#[test]
fn a_long_argument_not_ended_as_it_should_be_is_refused() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    let mut bytes = b"*2\r\n$4\r\nECHO\r\n$70000\r\n".to_vec();
    bytes.extend(value(70_002, 5).into_bytes());
    client.write(&bytes);
    assert_eq!(
        client.read(),
        "-ERR Protocol error: bulk string not terminated"
    );
    assert!(client.closed());
}

#[test]
fn a_client_that_leaves_in_a_long_argument_is_forgotten() {
    let addr = start(Config::default);
    let mut admin = Client::new(addr);
    let mut client = Client::new(addr);
    client.write(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1000000\r\n");
    client.write(value(100_000, 6).as_bytes());
    drop(client);
    admin.until("INFO clients", |info| {
        info.contains("connected_clients:1\r")
    });
    assert_eq!(admin.run("EXISTS k"), ":0");
}
