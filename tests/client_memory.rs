//! Past `maxmemory-clients` the largest clients are closed.

mod common;

use common::{Client, start};
use mq_kv::server::{ClientMemory, Config};

#[test]
fn the_largest_go_and_the_spared_stay() {
    let addr = start(|| Config {
        client_memory: ClientMemory::Bytes(8 * 1024 * 1024),
        ..Config::default()
    });
    let mut admin = Client::new(addr);
    assert_eq!(admin.run("CLIENT NO-EVICT ON"), "+OK");
    let value = "v".repeat(1024 * 1024);
    admin.send_args(&["SET", "big", &value]);
    assert_eq!(admin.read(), "+OK");

    let mut small = Client::new(addr);
    assert_eq!(small.run("PING"), "+PONG");
    // Asks for far more than the limit and reads none of it.
    let mut hoarder = Client::new(addr);

    for _ in 0..32 {
        hoarder.send("GET big");
    }

    admin.until("INFO stats", |v| v.contains("evicted_clients:1"));
    // Reset rather than ended where it had sent what was not read, so the
    // server is asked, which has this one and `small` left.
    admin.until("INFO clients", |v| v.contains("connected_clients:2\r\n"));
    assert_eq!(small.run("PING"), "+PONG");

    // The spared one may hold what it likes.
    assert_eq!(admin.run("PING"), "+PONG");
    assert_eq!(admin.run("CONFIG SET maxmemory-clients 5%"), "+OK");
    assert_eq!(
        admin.run("CONFIG GET maxmemory-clients"),
        "[maxmemory-clients 5%]"
    );
    assert!(
        admin
            .run("CONFIG SET maxmemory-clients 101%")
            .starts_with('-')
    );
}

#[test]
fn a_transaction_counts_as_what_its_client_holds() {
    let addr = start(|| Config {
        client_memory: ClientMemory::Bytes(8 * 1024 * 1024),
        ..Config::default()
    });
    let mut client = Client::new(addr);
    assert_eq!(client.run("MULTI"), "+OK");
    let value = "v".repeat(1024 * 1024);

    // Each is read and replied to before the next, so no buffer holds them.
    for queued in 0.. {
        client.send_args(&["SET", "k", &value]);
        assert_eq!(client.read(), "+QUEUED");

        if queued == 4 {
            break;
        }
    }

    let mut admin = Client::new(addr);
    assert!(admin.run("INFO stats").contains("evicted_clients:0\r\n"));

    // It may be closed before the last of them.
    while client.try_send_args(&["SET", "k", &value]) {}

    admin.until("INFO stats", |v| v.contains("evicted_clients:1"));
    assert_eq!(admin.run("GET k"), "$-1");
}
