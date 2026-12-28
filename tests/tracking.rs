//! `CLIENT TRACKING`: a client that caches what it read hears when it changes.

mod common;

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::time::Duration;

use common::{Client, serve, start};
use mq_kv::address::Address;
use mq_kv::server::{Config, Store};

/// A client that speaks RESP3 and has run `command`.
fn tracker(addr: SocketAddr, command: &str) -> Client {
    let mut client = Client::new(addr);
    client.send("HELLO 3");
    // A map, whose last value is the role.
    while !matches!(client.read().as_str(), "master" | "replica") {}
    assert_eq!(client.run(command), "+OK");
    client
}

/// What a client was sent before the reply to a `PING`.
fn told(client: &mut Client) -> Vec<String> {
    client.send("PING");
    let mut messages = Vec::new();

    loop {
        match client.read().as_str() {
            "+PONG" => return messages,
            ">2" => {
                let what = client.read();
                messages.push(format!("{what} {}", client.read()));
            }
            other => panic!("{other}"),
        }
    }
}

#[test]
fn a_change_is_told_once_to_those_who_read_the_key() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut reader = tracker(addr, "CLIENT TRACKING ON");
    let mut other = tracker(addr, "CLIENT TRACKING ON");
    writer.run("MSET a 1 b 2");
    assert_eq!(reader.run("GET a"), "1");
    assert_eq!(told(&mut reader), [""; 0]);

    writer.run("SET a 2");
    writer.run("SET a 3");
    writer.run("SET b 3");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);
    assert_eq!(told(&mut other), [""; 0]);

    // After it reads the key again, it is told again.
    assert_eq!(reader.run("GET a"), "3");
    writer.run("DEL a");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);

    reader.run("GET b");
    writer.run("FLUSHALL");
    assert_eq!(told(&mut reader), ["invalidate _"]);

    reader.run("GET b");
    reader.run("CLIENT TRACKING OFF");
    writer.run("SET b 1");
    assert_eq!(told(&mut reader), [""; 0]);
}

#[test]
fn keys_that_go_by_themselves_are_told() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut reader = tracker(addr, "CLIENT TRACKING ON");
    // Long enough to be read first even on a busy machine.
    writer.run("SET a 1 PX 500");
    assert_eq!(reader.run("GET a"), "1");
    std::thread::sleep(Duration::from_millis(900));
    assert_eq!(told(&mut reader), ["invalidate [a]"]);
}

#[test]
fn what_a_transaction_or_a_script_reads_counts() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut reader = tracker(addr, "CLIENT TRACKING ON");
    writer.run("MSET a 1 b 2");
    reader.run("MULTI");
    reader.run("GET a");
    assert_eq!(reader.run("EXEC"), "[1]");
    writer.run("SET a 2");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);

    assert_eq!(reader.run("MQ.EVAL kv_get(\"b\") 1 b"), "2");
    writer.run("SET b 3");
    assert_eq!(told(&mut reader), ["invalidate [b]"]);

    // Its own change is told after the reply, unless it does not want to know.
    reader.run("GET a");
    assert_eq!(reader.run("SET a 3"), "+OK");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);
    reader.run("CLIENT TRACKING ON NOLOOP");
    reader.run("GET a");
    assert_eq!(reader.run("SET a 4"), "+OK");
    assert_eq!(told(&mut reader), [""; 0]);
}

/// What a client reads after its own change is as it will be seen, so a change
/// after that is news, though its own is not.
#[test]
fn a_read_counts_from_where_it_is_in_a_transaction() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut reader = tracker(addr, "CLIENT TRACKING ON NOLOOP");

    reader.run("MULTI");
    reader.run("SET a 1");
    reader.run("GET a");
    assert_eq!(reader.run("EXEC"), "[+OK 1]");
    assert_eq!(told(&mut reader), [""; 0]);
    writer.run("SET a 2");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);

    let script = "MQ.EVAL kv_incr(\"a\")|kv_get(\"a\") 1 a";
    assert_eq!(reader.run(script), "3");
    writer.run("SET a 2");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);
}

/// Though it was also its own, which it does not want to know of.
#[test]
fn a_change_by_another_is_told_among_those_by_itself() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut reader = tracker(addr, "CLIENT TRACKING ON BCAST NOLOOP");
    reader.run("SET a 0");
    assert_eq!(told(&mut reader), [""; 0]);

    // Whether they are told together depends on when they arrive.
    for _ in 0..200 {
        writer.send("SET a 1");
        reader.send("SET a 2");
        writer.read();

        let mut seen = 0;

        while seen < 2 {
            match reader.read().as_str() {
                "+OK" => seen += 1,
                ">2" => {
                    assert_eq!(reader.read(), "invalidate");
                    assert_eq!(reader.read(), "[a]");
                    seen += 1;
                }
                other => panic!("{other}"),
            }
        }
    }
}

#[test]
fn a_client_chooses_what_is_remembered() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut reader = tracker(addr, "CLIENT TRACKING ON OPTIN");
    writer.run("MSET a 1 b 2");
    reader.run("GET a");
    reader.run("CLIENT CACHING YES");
    reader.run("GET b");
    reader.run("GET a");
    writer.run("MSET a 2 b 3");
    assert_eq!(told(&mut reader), ["invalidate [b]"]);

    let mut reader = tracker(addr, "CLIENT TRACKING ON OPTOUT");
    reader.run("CLIENT CACHING NO");
    reader.run("GET a");
    reader.run("GET b");
    writer.run("MSET a 2 b 3");
    assert_eq!(told(&mut reader), ["invalidate [b]"]);
}

#[test]
fn a_prefix_covers_keys_never_read_but_only_those_allowed() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    let mut all = tracker(addr, "CLIENT TRACKING ON BCAST PREFIX user: PREFIX job:");
    writer.run("ACL SETUSER weak on >pw ~user:1* +@all");
    let mut weak = tracker(addr, "AUTH weak pw");
    assert_eq!(weak.run("CLIENT TRACKING ON BCAST"), "+OK");

    writer.run("SET user:1 a");
    assert_eq!(told(&mut all), ["invalidate [user:1]"]);
    assert_eq!(told(&mut weak), ["invalidate [user:1]"]);
    writer.run("SET user:2 a");
    writer.run("SET other a");
    writer.run("SET job:1 a");
    assert_eq!(told(&mut weak), [""; 0]);
    let told = told(&mut all).concat();
    assert!(told.contains("user:2") && told.contains("job:1"), "{told}");
    assert!(!told.contains("other"), "{told}");
}

#[test]
fn keys_of_a_database_that_is_not_allowed_are_not_told_of() {
    let addr = start(Config::default);
    let mut writer = Client::new(addr);
    writer.run("ACL SETUSER weak on >pw ~* +@all db=1");
    let mut weak = tracker(addr, "AUTH weak pw");
    assert_eq!(weak.run("CLIENT TRACKING ON BCAST"), "+OK");

    writer.run("SET hidden a");
    assert_eq!(told(&mut weak), [""; 0]);
    writer.run("SELECT 1");
    writer.run("SET shown a");
    assert_eq!(told(&mut weak), ["invalidate [shown]"]);
}

#[test]
fn an_old_client_hears_on_another_connection() {
    let addr = start(Config::default);
    let (mut listener, mut reader, mut writer) =
        (Client::new(addr), Client::new(addr), Client::new(addr));
    let id = listener.run("CLIENT ID").replace(':', "");
    listener.run("SUBSCRIBE __redis__:invalidate");
    let redirect = format!("CLIENT TRACKING ON REDIRECT {id}");
    assert_eq!(reader.run(&redirect), "+OK");
    assert_eq!(reader.run("CLIENT GETREDIR"), format!(":{id}"));

    writer.run("SET a 1");
    reader.run("GET a");
    writer.run("SET a 2");
    assert_eq!(listener.read(), "[message __redis__:invalidate [a]]");
    writer.run("FLUSHALL");
    assert_eq!(listener.read(), "[message __redis__:invalidate $-1]");

    // No one can have another user's connection told.
    writer.run("ACL SETUSER weak on >pw ~* +@all");
    let mut weak = Client::new(addr);
    weak.run("AUTH weak pw");
    assert!(weak.run(&redirect).contains("does not exist"));

    writer.run("SET a 1");
    reader.run("GET a");
    drop(listener);
    writer.until("CLIENT LIST", |v| !v.contains(&format!("id={id} ")));
    writer.run("SET a 2");
    let info = reader.run("CLIENT TRACKINGINFO");
    assert!(info.contains("broken_redirect"), "{info}");
}

#[test]
fn only_so_many_keys_are_remembered() {
    let addr = start(|| Config {
        tracked_keys: NonZeroUsize::new(10),
        ..Config::default()
    });
    let mut reader = tracker(addr, "CLIENT TRACKING ON");

    for n in 0..30 {
        reader.send(&format!("GET k{n}"));
    }

    // Whoever read a key that is forgotten is told as if it had changed.
    let mut messages = 0;
    let mut replies = 0;

    while replies < 30 || messages < 20 {
        match reader.read().as_str() {
            "_" => replies += 1,
            ">2" => {
                assert_eq!(reader.read(), "invalidate");
                reader.read();
                messages += 1;
            }
            other => panic!("{other}"),
        }
    }

    let stats = Client::new(addr).run("INFO stats");
    assert!(stats.contains("tracking_total_keys:10\r\n"), "{stats}");
}

#[test]
fn a_replica_tells_its_own_clients() {
    let primary = start(Config::default);
    let replica = serve(move || {
        let mut store = Store::new(Config::default());
        store.follow(Address::new("127.0.0.1", primary.port()));
        store
    });
    let mut writer = Client::new(primary);
    writer.run("SET a 1");
    let mut reader = tracker(replica, "CLIENT TRACKING ON");
    let mut probe = Client::new(replica);
    probe.until("GET a", |v| v == "1");
    told(&mut reader);
    assert_eq!(reader.run("GET a"), "1");
    writer.run("SET a 2");
    probe.until("GET a", |v| v == "2");
    assert_eq!(told(&mut reader), ["invalidate [a]"]);
}

#[test]
fn replies_can_be_left_out() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    client.send("CLIENT REPLY SKIP");
    client.send("SET a 1");
    assert_eq!(client.run("GET a"), "1");
    client.send("CLIENT REPLY OFF");
    client.send("INCR a");
    client.send("NONSENSE");
    client.send("CLIENT REPLY SKIP");
    client.send("INCR a");
    assert_eq!(client.run("CLIENT REPLY ON"), "+OK");
    assert_eq!(client.run("GET a"), "3");
}

#[test]
fn a_waiting_client_can_be_let_go() {
    let addr = start(Config::default);
    let (mut admin, mut waiter) = (Client::new(addr), Client::new(addr));
    let id = waiter.run("CLIENT ID").replace(':', "");
    assert_eq!(admin.run(&format!("CLIENT UNBLOCK {id}")), ":0");

    for (how, reply) in [("", "*-1"), (" TIMEOUT", "*-1"), (" ERROR", "-UNBLOCKED")] {
        waiter.send("BLPOP none 0");
        admin.until("INFO clients", |v| v.contains("blocked_clients:1"));
        assert_eq!(admin.run(&format!("CLIENT UNBLOCK {id}{how}")), ":1");
        let got = waiter.read();
        assert!(got.starts_with(reply), "{got}");
    }

    assert_eq!(waiter.run("PING"), "+PONG");
}
