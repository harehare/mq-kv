//! Filling a server from a dump of Valkey.

use std::fs;

use mq_kv::rdb;

mod common;
#[path = "data/valkey_dump.rs"]
mod valkey_dump;
use common::{Client, free_addr, program, temp};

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
    fs::write(&dump, valkey_dump::dump()).unwrap();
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

    let mut damaged = valkey_dump::dump();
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
    let dump = valkey_dump::dump();
    let end = dump.len() - 8;

    for at in 9..end {
        for value in [0, 1, 0x7f, 0x80, 0xc3, 0xff, dump[at].wrapping_add(1)] {
            let mut file = dump.clone();
            file[at] = value;
            // Or the checksum alone would catch it.
            file[end..].fill(0);
            let _ = rdb::load(&file, 0);
        }
    }
}

/// `DUMP` of Valkey 9.2.2 for `SET`, `HSET`, `ZADD` and `RPUSH`.
const PAYLOADS: [(&str, &str, &str); 4] = [
    ("000568656c6c6f5100c587ab9406f9ae77", "GET k", "hello"),
    (
        "101414000000040081610201018162028374776f04ff5100a2ddc1c7822fe56f",
        "HMGET k a b",
        "[1 two]",
    ),
    (
        "110f0f000000020081610283312e3504ff5100aef91afbe343f3e5",
        "ZRANGE k 0 -1 WITHSCORES",
        "[a 1.5]",
    ),
    (
        "1201020d0d0000000200816102816202ff5100ce1e7e6b708c35cc",
        "LRANGE k 0 -1",
        "[a b]",
    ),
];

#[test]
fn restore_takes_what_valkey_dumps() {
    let dir = temp("rdb-restore");
    fs::create_dir_all(&dir).unwrap();
    let log = dir.join("log.aof");
    let log = log.to_str().unwrap();
    let (mut server, mut client) = program(&["--aof", log]);
    let bytes = |hex: &str| -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    };
    let restore = |client: &mut Client, key: &str, payload: &[u8]| {
        let args = [b"RESTORE", key.as_bytes(), b"0", payload, b"REPLACE"];
        let mut out = Vec::new();
        mq_kv::resp::encode_command(&args.map(<[u8]>::to_vec), &mut out);
        client.write(&out);
        client.read()
    };

    for (i, (hex, command, reply)) in PAYLOADS.iter().enumerate() {
        let key = format!("k{i}");
        assert_eq!(restore(&mut client, &key, &bytes(hex)), "+OK", "{command}");
        assert_eq!(
            client.run(&command.replace(" k", &format!(" {key}"))),
            *reply
        );
    }

    let good = bytes(PAYLOADS[0].0);
    let mut bad = good.clone();
    bad[2] ^= 1;
    assert!(restore(&mut client, "bad", &bad).contains("version or checksum"));
    assert!(restore(&mut client, "bad", &good[..5]).contains("version or checksum"));
    assert_eq!(client.run("EXISTS bad"), ":0");

    // The log brings them back.
    server.kill().unwrap();
    server.wait().unwrap();
    let (mut server, mut client) = program(&["--aof", log]);

    for (i, (_, command, reply)) in PAYLOADS.iter().enumerate() {
        let command = command.replace(" k", &format!(" k{i}"));
        assert_eq!(client.run(&command), *reply, "{command}");
    }

    server.kill().unwrap();
    server.wait().unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

/// What `--export-rdb` writes is read back by `--import-rdb` as it was.
#[test]
fn what_is_exported_is_there_again_after_an_import() {
    let dir = common::temp("export");
    let (log, file) = (dir.join("data.aof"), dir.join("dump.rdb"));
    let (log, file) = (log.to_str().unwrap(), file.to_str().unwrap());
    let reads = [
        "GET s",
        "EXPIRETIME s",
        "LRANGE l 0 -1",
        "SMEMBERS set",
        "ZRANGE z 0 -1 WITHSCORES",
        "HGETALL h",
        "HEXPIRETIME h FIELDS 2 a b",
        "PHGETALL ph p",
        "XRANGE x - +",
        "XPENDING x g",
        "XINFO GROUPS x",
        "DBSIZE",
    ];

    let (mut server, mut client) = common::program(&["--aof", log]);
    let mut writes: Vec<String> = [
        "SET s v EXAT 4000000000",
        "RPUSH l a b c",
        "SADD set one",
        "ZADD z 1.5 a -inf b",
        "HSET h a 1 b 2",
        "HEXPIREAT h 4000000000 FIELDS 1 a",
        "PHSET ph p FIELDS 1 f v",
        "XGROUP CREATE x g 0 MKSTREAM",
    ]
    .map(String::from)
    .into();
    // More than one node of them, with a later `ms` and an earlier `seq`.
    writes.extend((1..=250).map(|i| format!("XADD x {i}-{} field {i}", i % 2)));
    writes.push("XREADGROUP GROUP g me COUNT 3 STREAMS x >".into());
    writes.push("XDEL x 2-0 200-0".into());

    for line in &writes {
        let reply = client.run(line);
        assert!(!reply.starts_with('-'), "{line}: {reply}");
    }

    client.run("MD.SET doc text");
    let before: Vec<String> = reads.iter().map(|line| client.run(line)).collect();
    client.send("SHUTDOWN");
    assert!(server.wait().unwrap().success());

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_mq-kv"))
        .args(["--aof", log, "--export-rdb", file])
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{said}");
    assert!(said.contains("left out 1 of type markdown"), "{said}");

    let (mut server, mut client) = common::program(&["--import-rdb", file]);
    let after: Vec<String> = reads.iter().map(|line| client.run(line)).collect();

    // Without the Markdown.
    let (keys, rest) = before.split_last().unwrap();
    assert_eq!(after[..rest.len()], *rest);
    assert_eq!((keys.as_str(), after[rest.len()].as_str()), (":8", ":7"));
    server.kill().unwrap();
    server.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
