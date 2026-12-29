mod common;

use std::time::{Duration, Instant};

use common::{Client, serve, start, temp};
use mq_kv::aof::{Aof, Fsync};
use mq_kv::db::{Databases, DbIndex};
use mq_kv::server::{Config, Store};

/// Waits until `count` commands of this name have run.
fn ran(c: &mut Client, name: &str, count: usize) {
    let wanted = format!("cmdstat_{name}:calls={count},");
    c.until("INFO commandstats", |stats| stats.contains(&wanted));
}

#[test]
fn a_push_wakes_the_longest_waiting_client() {
    let addr = start(Config::default);
    let (mut first, mut second) = (Client::new(addr), Client::new(addr));
    let mut pusher = Client::new(addr);
    first.send("BLPOP q other 0");
    ran(&mut pusher, "blpop", 1);
    second.send("BLPOP q 0");
    // Sent while blocked: runs after the reply.
    second.send("PING");
    ran(&mut pusher, "blpop", 2);

    assert_eq!(pusher.run("RPUSH q a b c"), ":3");
    assert_eq!(first.read(), "[q a]");
    assert_eq!(second.read(), "[q b]");
    assert_eq!(second.read(), "+PONG");
    assert_eq!(pusher.run("LRANGE q 0 -1"), "[c]");
    assert_eq!(first.run("BRPOP q 0"), "[q c]");
}

#[test]
fn waiting_ends_at_the_timeout() {
    let mut c = Client::new(start(Config::default));
    let started = Instant::now();
    assert_eq!(c.run("BLPOP q 0.05"), "*-1");
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert!(c.run("BZPOPMIN z 0.01").starts_with("*-1"));
    assert!(c.run("BLPOP q -1").starts_with("-ERR timeout is negative"));
    assert!(c.run("BLPOP q x").starts_with("-ERR timeout is not"));
    // Inside a transaction nothing waits.
    c.run("MULTI");
    c.run("BLPOP q 0");
    assert_eq!(c.run("EXEC"), "[*-1]");
}

#[test]
fn moves_wake_each_other_and_wrong_types_do_not() {
    let addr = start(Config::default);
    let (mut mover, mut popper) = (Client::new(addr), Client::new(addr));
    let mut pusher = Client::new(addr);
    mover.send("BLMOVE a b LEFT RIGHT 0");
    ran(&mut pusher, "blmove", 1);
    popper.send("BLPOP b 0");
    ran(&mut pusher, "blpop", 1);

    // Not a list: both go on waiting.
    pusher.run("SET a x");
    pusher.run("DEL a");
    pusher.run("LPUSH a item");
    assert_eq!(mover.read(), "item");
    assert_eq!(popper.read(), "[b item]");
    assert_eq!(pusher.run("EXISTS a b"), ":0");

    let mut z = Client::new(addr);
    z.send("BZPOPMAX z 0");
    ran(&mut pusher, "bzpopmax", 1);
    pusher.run("ZADD z 1 low 2 high");
    assert_eq!(z.read(), "[z high 2]");
}

#[test]
fn a_disconnected_waiter_takes_nothing() {
    let addr = start(Config::default);
    let mut pusher = Client::new(addr);
    let mut gone = Client::new(addr);
    gone.send("BLPOP q 0");
    ran(&mut pusher, "blpop", 1);
    drop(gone);
    pusher.until("INFO clients", |info| info.contains("connected_clients:1"));
    pusher.run("LPUSH q kept");
    assert_eq!(pusher.run("LLEN q"), ":1");
}

#[test]
fn pops_made_for_waiters_are_logged() {
    let dir = temp("blocking");
    let path = dir.join("data.aof");
    let file = path.clone();
    let addr = serve(move || {
        let mut store = Store::new(Config::default());
        store.aof = Some(Aof::open(&file, Fsync::Always, &mut store.dbs).unwrap());
        store
    });
    let (mut waiter, mut pusher) = (Client::new(addr), Client::new(addr));
    waiter.send("BLPOP q 0");
    ran(&mut pusher, "blpop", 1);
    pusher.run("RPUSH q a b");
    assert_eq!(waiter.read(), "[q a]");

    // The server still holds the lock, so replay a copy.
    let copy = dir.join("copy.aof");
    std::fs::copy(&path, &copy).unwrap();
    let mut dbs = Databases::default();
    Aof::open(&copy, Fsync::No, &mut dbs).unwrap();
    let db = &dbs[DbIndex::FIRST];

    let Some(mq_kv::db::Value::List(list)) = db.value(b"q") else {
        panic!("no list");
    };

    assert_eq!(list.iter().collect::<Vec<_>>(), [b"b"]);
}

#[test]
fn multi_pops_wait_with_the_timeout_first() {
    let addr = start(Config::default);
    let (mut waiter, mut pusher) = (Client::new(addr), Client::new(addr));
    waiter.send("BLMPOP 0 2 none list LEFT COUNT 5");
    pusher.run("RPUSH list a b");
    assert_eq!(waiter.read(), "[list [a b]]");

    waiter.send("BZMPOP 0 1 set MAX");
    pusher.run("ZADD set 1 a 2 b");
    assert_eq!(waiter.read(), "[set [[b 2]]]");

    assert_eq!(waiter.run("BLMPOP 0.01 1 none LEFT"), "*-1");
}

#[test]
fn an_added_entry_wakes_every_reader_of_a_stream() {
    let addr = start(Config::default);
    let (mut first, mut second) = (Client::new(addr), Client::new(addr));
    let mut writer = Client::new(addr);
    writer.run("XADD s 1-1 old 1");
    // `$` is what is added from here on, however often the key changes.
    first.send("XREAD BLOCK 0 STREAMS s $");
    second.send("XREAD COUNT 1 BLOCK 0 STREAMS other s 0 1-1");
    ran(&mut writer, "xread", 2);
    writer.run("XADD s 2-1 new 2");
    assert_eq!(first.read(), "[[s [[2-1 [new 2]]]]]");
    assert_eq!(second.read(), "[[s [[2-1 [new 2]]]]]");

    let started = Instant::now();
    assert_eq!(first.run("XREAD BLOCK 50 STREAMS s $"), "*-1");
    assert!(started.elapsed() >= Duration::from_millis(50));
    // Without BLOCK it does not wait.
    assert_eq!(first.run("XREAD STREAMS s $"), "*-1");

    // `+` has the last entry at once, and without one waits as `$` does.
    let last = "[[s [[2-1 [new 2]]]]]";
    assert_eq!(first.run("XREAD BLOCK 0 STREAMS s +"), last);
    first.send("XREAD BLOCK 0 STREAMS none +");
    ran(&mut writer, "xread", 6);
    writer.run("XADD none 1-1 f v");
    assert_eq!(first.read(), "[[none [[1-1 [f v]]]]]");
}

#[test]
fn each_new_entry_goes_to_one_reader_of_a_group() {
    let addr = start(Config::default);
    let (mut first, mut second) = (Client::new(addr), Client::new(addr));
    let mut writer = Client::new(addr);
    writer.run("XGROUP CREATE s g $ MKSTREAM");
    first.send("XREADGROUP GROUP g a BLOCK 0 STREAMS s >");
    ran(&mut writer, "xreadgroup", 1);
    second.send("XREADGROUP GROUP g b BLOCK 0 STREAMS s >");
    ran(&mut writer, "xreadgroup", 2);

    writer.run("XADD s 1-1 n 1");
    assert_eq!(first.read(), "[[s [[1-1 [n 1]]]]]");
    writer.run("XADD s 2-1 n 2");
    assert_eq!(second.read(), "[[s [[2-1 [n 2]]]]]");

    // Whoever waits for a group that goes is told so.
    first.send("XREADGROUP GROUP g a BLOCK 0 STREAMS s >");
    ran(&mut writer, "xreadgroup", 3);
    writer.run("DEL s");
    assert!(first.read().starts_with("-NOGROUP"));

    writer.run("XGROUP CREATE s g $ MKSTREAM");
    first.send("XREADGROUP GROUP g a BLOCK 0 STREAMS s >");
    ran(&mut writer, "xreadgroup", 4);
    writer.run("SET s text");
    assert!(first.read().starts_with("-WRONGTYPE"));
}

#[test]
fn a_waiting_group_reader_takes_over_what_waits_too_long() {
    let addr = start(Config::default);
    let (mut first, mut second) = (Client::new(addr), Client::new(addr));
    first.run("XGROUP CREATE s g $ MKSTREAM");
    first.run("XADD s 1-1 n 1");
    assert_eq!(
        first.run("XREADGROUP GROUP g a STREAMS s >"),
        "[[s [[1-1 [n 1]]]]]"
    );

    // Nothing is written meanwhile: time alone wakes it.
    let started = Instant::now();
    let reply = second.run("XREADGROUP GROUP g b BLOCK 0 CLAIM 100 STREAMS s >");
    assert!(started.elapsed() >= Duration::from_millis(50), "{reply}");
    assert!(reply.starts_with("[[s [[1-1 [n 1] :1"), "{reply}");
    assert!(reply.ends_with(":1]]]]"), "{reply}");
    let held = second.run("XPENDING s g - + 10");
    assert!(held.starts_with("[[1-1 b "), "{held}");

    // What is given to another while it waits is taken over in turn.
    second.run("XACK s g 1-1");
    second.send("XREADGROUP GROUP g b BLOCK 0 CLAIM 200 STREAMS s >");
    first.run("XADD s 2-1 n 2");
    assert_eq!(second.read(), "[[s [[2-1 [n 2] :0 :0]]]]");

    // And the timeout still ends it.
    second.run("XACK s g 2-1");
    assert_eq!(
        second.run("XREADGROUP GROUP g b BLOCK 30 CLAIM 100000 STREAMS s >"),
        "*-1"
    );
}
