//! `MIGRATE` between two servers.

mod common;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::{Duration, Instant};

use common::{Client, start};
use mq_kv::server::Config;

fn pair() -> (Client, Client, u16) {
    let (from, to) = (start(Config::default), start(Config::default));
    (Client::new(from), Client::new(to), to.port())
}

/// `run`, with `""` as an empty argument.
fn run(client: &mut Client, command: &str) -> String {
    let args: Vec<Vec<u8>> = command
        .split(' ')
        .map(|a| if a == "\"\"" { "" } else { a }.into())
        .collect();
    let mut out = Vec::new();
    mq_kv::resp::encode_command(&args, &mut out);
    client.write(&out);
    client.read()
}

#[test]
fn every_type_arrives_as_it_was() {
    let (mut a, mut b, port) = pair();
    let reads = [
        "GET s",
        "LRANGE l 0 -1",
        "HGETALL h",
        "SMEMBERS set",
        "ZRANGE z 0 -1 WITHSCORES",
        "XRANGE x - +",
        "MD.GET m",
        "MEM.GET notes 1",
    ];

    for write in [
        "SET s v EX 1000",
        "RPUSH l 1 2 3",
        "HSET h a 1",
        "SADD set m",
        "ZADD z 1.5 m",
        "XADD x 1-1 f v",
        "MD.SET m #title",
        "MEM.ADD notes text",
    ] {
        assert!(!a.run(write).starts_with('-'), "{write}");
    }

    let before = reads.map(|read| a.run(read));
    let keys = "KEYS s l h missing set z x m notes";
    let moved = run(
        &mut a,
        &format!("MIGRATE 127.0.0.1 {port} \"\" 0 5000 {keys}"),
    );
    assert_eq!(moved, "+OK");
    assert_eq!(a.run("DBSIZE"), ":0");
    assert_eq!(reads.map(|read| b.run(read)), before);
    assert_eq!(b.run("TTL l"), ":-1");
    let ttl: u64 = b.run("TTL s")[1..].parse().unwrap();
    assert!((990..=1000).contains(&ttl), "{ttl}");
}

#[test]
fn only_what_arrived_goes_away() {
    let (mut a, mut b, port) = pair();
    let to = format!("MIGRATE 127.0.0.1 {port}");
    b.run("SET taken there");

    for key in ["free", "taken"] {
        a.run(&format!("SET {key} here"));
    }

    let busy = "-ERR Target instance replied with error: BUSYKEY Target key name already exists.";
    assert_eq!(
        run(&mut a, &format!("{to} \"\" 0 5000 KEYS taken free")),
        busy
    );
    assert_eq!(a.run("EXISTS taken"), ":1");
    assert_eq!(a.run("EXISTS free"), ":0");
    assert_eq!(
        (b.run("GET taken"), b.run("GET free")),
        ("there".into(), "here".into())
    );

    // A copy stays, too.
    assert_eq!(a.run(&format!("{to} taken 2 5000 COPY REPLACE")), "+OK");
    assert_eq!(a.run("GET taken"), "here");
    b.run("SELECT 2");
    assert_eq!(b.run("GET taken"), "here");

    // Nothing is sent where the database is not there.
    let refused = a.run(&format!("{to} taken 99 5000"));
    assert!(
        refused.contains("ERR DB index is out of range"),
        "{refused}"
    );
    assert_eq!(a.run("EXISTS taken"), ":1");
    assert_eq!(a.run(&format!("{to} missing 0 5000")), "+NOKEY");
}

#[test]
fn it_logs_in_and_keeps_the_password_to_itself() {
    let (mut a, mut b, port) = pair();
    b.run("CONFIG SET requirepass sesame");
    a.run("CONFIG SET slowlog-log-slower-than 0");
    a.run("SET k v");
    let to = format!("MIGRATE 127.0.0.1 {port} k 0 5000");

    for refused in [to.clone(), format!("{to} AUTH wrong")] {
        assert!(a.run(&refused).starts_with("-ERR Target instance"));
        assert_eq!(a.run("EXISTS k"), ":1");
    }

    assert_eq!(a.run(&format!("{to} COPY AUTH2 default sesame")), "+OK");
    assert_eq!(a.run(&format!("{to} REPLACE AUTH sesame")), "+OK");
    let log = a.run("SLOWLOG GET 100");
    assert!(log.contains("MIGRATE") && !log.contains("sesame"), "{log}");
}

#[test]
fn keys_stay_when_the_other_does_not_answer() {
    let (mut a, _, _) = pair();
    a.run("SET k v");
    a.run("SET l v");
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let begun = Instant::now();
    let reply = a.run(&format!("MIGRATE 127.0.0.1 {port} k 0 200"));
    assert!(reply.starts_with("-IOERR"), "{reply}");
    assert!(begun.elapsed() < Duration::from_secs(5));
    assert_eq!(a.run("EXISTS k"), ":1");

    // One that takes the first key and then goes away.
    let halfway = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = halfway.local_addr().unwrap().port();
    let other = std::thread::spawn(move || {
        let (mut stream, _) = halfway.accept().unwrap();
        let mut input = [0; 4096];
        assert!(stream.read(&mut input).unwrap() > 0);
        stream.write_all(b"+OK\r\n").unwrap();
        assert!(stream.read(&mut input).unwrap() > 0);
        stream.write_all(b"+OK\r\n").unwrap();
    });
    let reply = run(
        &mut a,
        &format!("MIGRATE 127.0.0.1 {port} \"\" 0 5000 KEYS k l"),
    );
    assert!(reply.starts_with("-IOERR"), "{reply}");
    other.join().unwrap();
    assert_eq!(
        (a.run("EXISTS k"), a.run("EXISTS l")),
        (":0".into(), ":1".into())
    );
}

#[test]
fn a_user_needs_every_key() {
    let (mut a, _, port) = pair();
    a.run("ACL SETUSER u on nopass +@all ~mine:*");
    a.run("SET other v");
    a.run("AUTH u x");
    let to = format!("MIGRATE 127.0.0.1 {port}");

    // The password is no key, and does not hide those after it.
    for command in [
        format!("{to} other 0 100"),
        format!("{to} \"\" 0 100 KEYS mine:1 other"),
        format!("{to} \"\" 0 100 AUTH KEYS KEYS other"),
        format!("{to} \"\" 0 100 AUTH2 KEYS mine:1 KEYS other"),
    ] {
        let reply = run(&mut a, &command);
        assert!(reply.starts_with("-NOPERM"), "{command}: {reply}");
    }

    assert_eq!(
        run(&mut a, &format!("{to} \"\" 0 100 KEYS mine:1")),
        "+NOKEY"
    );
}
