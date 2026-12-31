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
    assert!(hoarder.closed());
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
