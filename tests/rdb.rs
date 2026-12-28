//! Filling a server from a dump of Valkey.

use std::fs;

use mq_kv::rdb;

mod common;
use common::{Client, free_addr, program, temp};

/// Written by Valkey 9.2.2: a key or two of each type, and one in database 3.
const DUMP: &[u8] = include_bytes!("data/valkey-9.2.rdb");

fn check(client: &mut Client) {
    for (command, reply) in [
        ("GET s", "hello"),
        ("GET n", "40000"),
        ("STRLEN long", ":200"),
        ("PEXPIRETIME kept", ":4102444800000"),
        ("EXISTS gone", ":0"),
        ("LRANGE l 0 -1", "[a 1 -5 100000]"),
        ("SCARD si", ":3"),
        ("SISMEMBER si 100000", ":1"),
        ("SCARD sl", ":2"),
        ("SCARD sbig", ":2"),
        ("ZRANGE z 0 -1 WITHSCORES", "[a 1.5 b inf]"),
        ("ZSCORE zbig a", "2.5"),
        ("HMGET h a b", "[1 two]"),
        ("HGET hbig a", "1"),
        ("HEXPIRETIME ht FIELDS 2 a b", "[:4102444800 :-1]"),
        ("PHGET ph $.a x", "[1]"),
        ("XLEN st", ":2"),
        ("XRANGE st - +", "[[1-1 [f v]] [3-1 [g u]]]"),
        ("SELECT 3", "+OK"),
        ("GET other", "db3"),
        ("SELECT 0", "+OK"),
    ] {
        assert_eq!(client.run(command), reply, "{command}");
    }

    // The entry deleted while pending stays so.
    let pending = client.run("XPENDING st g");
    assert_eq!(pending, "[:2 1-1 2-1 [[alice 2]]]");
}

#[test]
fn a_dump_of_valkey_is_imported_and_kept_in_the_log() {
    let dir = temp("rdb-import");
    fs::create_dir_all(&dir).unwrap();
    let dump = dir.join("dump.rdb");
    fs::write(&dump, DUMP).unwrap();
    let (dump, log) = (dump.to_str().unwrap(), dir.join("log.aof"));
    let log = log.to_str().unwrap();

    let (mut server, mut client) = program(&["--import-rdb", dump, "--aof", log]);
    check(&mut client);
    server.kill().unwrap();
    server.wait().unwrap();

    let (mut server, mut client) = program(&["--aof", log]);
    check(&mut client);
    server.kill().unwrap();
    server.wait().unwrap();

    // Not over data that is there.
    let again = std::process::Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["--import-rdb", dump, "--aof", log])
        .arg(free_addr().to_string())
        .output()
        .unwrap();
    assert!(!again.status.success());
    assert!(String::from_utf8_lossy(&again.stderr).contains("there is data already"));
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn what_cannot_be_read_is_refused() {
    let refused = |file: &[u8]| rdb::load(file, 0).err().expect("loaded");

    let mut damaged = DUMP.to_vec();
    damaged[40] ^= 1;
    assert!(refused(&damaged).contains("checksum"));

    // No checksum from here on.
    let file = |body: &[u8]| [body, &[255], &[0; 8]].concat();
    assert!(refused(&file(b"VALKEY099")).contains("newer"));
    assert!(refused(&file(b"VALKEY081\xf5\x01x")).contains("Lua"));
    assert!(refused(&file(b"VALKEY081\x07\x01k")).contains("type 7"));
    assert!(refused(&file(b"REDIS0012\x16\x01k")).contains("particular to Redis"));

    // The common types of Redis.
    let redis = file(b"REDIS0011\x00\x01k\x01v");
    assert_eq!(rdb::load(&redis, 0).unwrap().1.keys, 1);
}

#[test]
fn a_damaged_dump_never_makes_it_panic() {
    let end = DUMP.len() - 8;

    for at in 9..end {
        for value in [0, 1, 0x7f, 0x80, 0xc3, 0xff, DUMP[at].wrapping_add(1)] {
            let mut file = DUMP.to_vec();
            file[at] = value;
            // Or the checksum alone would catch it.
            file[end..].fill(0);
            let _ = rdb::load(&file, 0);
        }
    }
}
