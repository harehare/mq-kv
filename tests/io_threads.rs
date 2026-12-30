//! With threads for I/O, clients get the same replies in the same order.

#![cfg(feature = "io-threads")]

mod common;

use std::num::NonZeroUsize;

use mq_kv::server::Config;

#[test]
fn many_clients_get_their_own_replies_in_order() {
    let addr = common::start(|| Config {
        io_threads: NonZeroUsize::new(4).unwrap(),
        ..Config::default()
    });
    let mut clients: Vec<_> = (0..32).map(|_| common::Client::new(addr)).collect();

    for round in 0..50 {
        // All have asked before any reads, so that they are answered together.
        for (number, client) in clients.iter_mut().enumerate() {
            client.send(&format!("SET k{number} {number}-{round}"));
            client.send(&format!("GET k{number}"));
        }

        for (number, client) in clients.iter_mut().enumerate() {
            assert_eq!(client.read(), "+OK");
            assert_eq!(client.read(), format!("{number}-{round}"));
        }
    }
}

#[test]
fn replies_written_on_other_threads_stay_whole_and_in_order() {
    let addr = common::start(|| Config {
        io_threads: NonZeroUsize::new(4).unwrap(),
        ..Config::default()
    });
    let mut clients: Vec<_> = (0..8).map(|_| common::Client::new(addr)).collect();
    // Long enough to be handed to a thread, and in all far more than a socket
    // takes at once.
    let values: Vec<String> = (b'a'..b'i')
        .map(|letter| String::from(letter as char).repeat(300_000))
        .collect();

    for (number, client) in clients.iter_mut().enumerate() {
        client.send_args(&["SET", &format!("big{number}"), &values[number]]);
        assert_eq!(client.read(), "+OK");
    }

    for _ in 0..5 {
        // Nothing is read until all is asked, so writes stop part way.
        for (number, client) in clients.iter_mut().enumerate() {
            for turn in 0..20 {
                client.send(&format!("GET big{number}"));
                client.send(&format!("ECHO {turn}"));
            }
        }

        for (number, client) in clients.iter_mut().enumerate() {
            for turn in 0..20 {
                assert!(client.read() == values[number], "client {number}");
                assert_eq!(client.read(), turn.to_string());
            }
        }
    }

    // Gone while its replies are being written.
    for client in &mut clients {
        for _ in 0..20 {
            client.send("GET big0");
        }
    }

    drop(clients);
    assert_eq!(common::Client::new(addr).run("PING"), "+PONG");
}
