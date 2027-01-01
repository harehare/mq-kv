//! Commands changed at random, on keys of every type. None may panic: the server
//! has one thread, so one panic stops it for all. `SEED` picks another run, and
//! `ROUNDS` how long it is.

mod common;

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::time::Duration;

use mq_kv::command::{self, Context, Log, table};
use mq_kv::db::Db;
use mq_kv::resp::{BulkLimit, Reply, encode_command};
use mq_kv::server::Config;

const NOW: u64 = 1_800_000_000_000;

struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len())]
    }
}

const KEYS: &[&str] = &[
    "str", "num", "list", "set", "ints", "zset", "hash", "stream", "geo", "hll", "md", "mem", "no",
];

const VALUES: &[&str] = &[
    "0",
    "1",
    "-1",
    "2",
    "3",
    "10",
    "100",
    "-100",
    "65536",
    "2147483647",
    "2147483648",
    "4294967295",
    "4294967296",
    "9223372036854775807",
    "-9223372036854775808",
    "18446744073709551615",
    "0.5",
    "-0",
    "1e308",
    "-1e308",
    "inf",
    "-inf",
    "nan",
    "",
    " ",
    "a",
    "m1",
    "f1",
    "*",
    "$",
    ">",
    "=",
    "~",
    "?",
    "-",
    "+",
    "0-0",
    "1-1",
    "18446744073709551615-18446744073709551615",
    "1-*",
    "(1",
    "(inf",
    "[a",
    "[",
    "(",
    "#0",
    "#1",
    "i8",
    "u1",
    "u63",
    "i64",
    "u64",
    "[a-z]*",
    "\\",
    "\u{0}\u{1}",
    "é€",
    "{a}b",
    "m",
    "km",
    ".h1",
    "# t\n\ntext",
];

/// The words commands know, as the source spells them.
fn words() -> Vec<String> {
    fn collect(dir: &Path, into: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();

            if path.is_dir() {
                collect(&path, into);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(path).unwrap();

                for part in text.split("b\"").skip(1) {
                    let word = part.split('"').next().unwrap_or_default();

                    if (2..24).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_uppercase())
                    {
                        into.insert(word.to_string());
                    }
                }
            }
        }
    }

    let mut words = BTreeSet::new();
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/command");
    collect(&source, &mut words);
    words.into_iter().collect()
}

/// Commands as the tests and the comparison with Valkey write them, which are
/// mostly valid: a little change to one reaches further than random arguments.
fn examples() -> Vec<Vec<String>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut found = BTreeSet::new();

    for dir in ["tests", "scripts"] {
        for entry in std::fs::read_dir(root.join(dir)).unwrap() {
            let path = entry.unwrap().path();

            if !path.is_file() {
                continue;
            }

            let text = String::from_utf8_lossy(&std::fs::read(path).unwrap()).into_owned();

            for quoted in text.split(['"', '\'', '\n']) {
                let args: Vec<String> = quoted.split(' ').map(String::from).collect();
                let name = args[0].as_bytes();
                let spec = table::lookup(name);

                // In capitals, as commands are written and words are not.
                if spec.is_some_and(|s| s.accepts(args.len()))
                    && name.iter().all(|b| !b.is_ascii_lowercase())
                    && !quoted.contains('{')
                {
                    found.insert(args);
                }
            }
        }
    }

    // Of the groups, which the tests reach through a server.
    for line in [
        "XPENDING stream m1",
        "XPENDING stream m1 IDLE 0 - + 10 a",
        "XCLAIM stream m1 b 0 1-1 JUSTID",
        "XAUTOCLAIM stream m1 b 0 0 COUNT 10",
    ] {
        found.insert(line.split(' ').map(String::from).collect());
    }

    found.into_iter().collect()
}

/// Returns whether the reply was not an error.
fn run(db: &mut Db, args: &[Vec<u8>]) -> bool {
    let mut log = Log::default();
    let reply = command::execute(&mut Context::new(db, NOW, &mut log), args);
    !matches!(reply, Reply::Error(_))
}

/// One key of every type, named as in `KEYS`.
fn filled() -> Db {
    let mut db = Db::new();
    // Else a single command may take a gigabyte.
    db.max_bulk = BulkLimit::MIN;

    for line in [
        "SET str hello",
        "SET num 41",
        "RPUSH list a b c 1 2",
        "SADD set m1 m2 m3",
        "SADD ints 1 2 3",
        "ZADD zset 1 m1 2 m2 2 m3",
        "HSET hash f1 1 f2 two",
        "XADD stream 1-1 f1 v",
        "XADD stream 2-1 f1 w",
        "XGROUP CREATE stream m1 0",
        "XREADGROUP GROUP m1 a COUNT 1 STREAMS stream >",
        "GEOADD geo 13.3 38.1 m1 15.1 37.5 m2",
        "PFADD hll a b c",
        "MD.SET md #",
        "MEM.ADD mem text",
    ] {
        let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.into()).collect();
        run(&mut db, &args);
    }

    db
}

fn number(name: &str, default: u64) -> u64 {
    let wanted = std::env::var(name).ok();
    wanted.and_then(|n| n.parse().ok()).unwrap_or(default)
}

/// One of the examples, changed here and there.
fn changed(random: &mut Random, examples: &[Vec<String>], words: &[String]) -> Vec<Vec<u8>> {
    let arg = |random: &mut Random| -> Vec<u8> {
        let text: &str = match random.below(10) {
            0..=2 => random.pick(KEYS),
            3..=4 => random.pick(words),
            _ => random.pick(VALUES),
        };
        text.into()
    };
    let example = random.pick(examples);
    let mut args: Vec<Vec<u8>> = example.iter().map(|a| a.clone().into_bytes()).collect();

    // The key an example names is one there is, more often than not.
    if args.len() > 1 && random.below(2) == 0 {
        args[1] = (*random.pick(KEYS)).into();
    }

    for _ in 0..random.below(4) {
        // At the end too, but never in place of the name.
        let at = 1 + random.below(args.len());

        match random.below(5) {
            0 if at < args.len() => {
                args.remove(at);
            }
            1 => args.insert(at, arg(random)),
            2 if at < args.len() => args.push(args[at].clone()),
            _ if at < args.len() => args[at] = arg(random),
            _ => args.push(arg(random)),
        }
    }

    args
}

#[test]
fn no_command_panics_whatever_it_is_given() {
    let (seed, rounds) = (number("SEED", 1), number("ROUNDS", 100_000));
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (words, examples) = (words(), examples());
    assert!(words.len() > 100, "{}", words.len());
    assert!(examples.len() > 500, "{}", examples.len());
    let mut db = filled();
    let mut worked = 0;

    for round in 0..rounds {
        // What commands did to the keys is kept for a while, then undone.
        if round % 200 == 0 {
            db = filled();
        }

        let args = changed(&mut random, &examples, &words);

        match catch_unwind(AssertUnwindSafe(|| run(&mut db, &args))) {
            Ok(done) => worked += u64::from(done),
            Err(_) => {
                let shown: Vec<_> = args.iter().map(|a| String::from_utf8_lossy(a)).collect();
                panic!("SEED={seed} round {round}: {shown:?}");
            }
        }
    }

    // Else it is the parsing of arguments alone that is tried.
    assert!(worked > rounds / 10, "{worked} of {rounds}");
}

/// Whether a command would end the test or reach outside it.
fn leaves_be(args: &[Vec<u8>]) -> bool {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let has = |word: &str| args.iter().any(|a| a.eq_ignore_ascii_case(word.as_bytes()));

    matches!(
        name.as_str(),
        // Stop the server, follow or call another, or write files.
        "SHUTDOWN" | "REPLICAOF" | "SLAVEOF" | "FAILOVER" | "SYNC" | "MIGRATE" | "SAVE"
            | "BGSAVE" | "BGREWRITEAOF"
    )
        // Shut the test out, or hold it up.
        || (name == "CONFIG" && (has("requirepass") || has("appendonly") || has("REWRITE")))
        || (name == "ACL" && (has("default") || has("SAVE") || has("LOAD")))
        || (name == "CLIENT" && has("PAUSE"))
}

/// Sends `args` and reads up to the answer of a command after it. Returns
/// `false` if that does not come, as when the connection now waits for
/// something or has been closed.
fn answered(stream: &mut TcpStream, args: &[Vec<u8>]) -> bool {
    let mut out = Vec::new();
    encode_command(args, &mut out);
    encode_command(&[b"ECHO".to_vec(), b"end-of-reply".to_vec()], &mut out);

    if stream.write_all(&out).is_err() {
        return false;
    }

    let (mut got, mut chunk) = (Vec::new(), [0; 4096]);

    while !got.ends_with(b"end-of-reply\r\n") {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return false,
            Ok(n) => got.extend_from_slice(&chunk[..n]),
        }
    }

    true
}

/// How long a command may take before it is given up.
const PATIENCE: Duration = Duration::from_millis(100);
/// How long a server may be busy with the one given up. Setting the last bit of
/// the longest string takes seconds in a debug build.
const BUSY: Duration = Duration::from_secs(30);

fn connect(addr: SocketAddr, why: &str) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap_or_else(|e| panic!("{why}: {e}"));
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    stream
}

#[test]
fn a_server_outlives_whatever_its_clients_send() {
    let (seed, rounds) = (number("SEED", 1), number("ROUNDS", 100_000) / 10);
    let mut random = Random(seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1);
    let (words, examples) = (words(), examples());
    let addr = common::start(Config::default);
    let mut stream = connect(addr, "at the start");
    let mut last = Vec::new();

    for round in 0..rounds {
        let args = changed(&mut random, &examples, &words);

        if leaves_be(&args) {
            continue;
        }

        if !answered(&mut stream, &args) {
            let shown: Vec<_> = last
                .iter()
                .chain(&args)
                .map(|a| String::from_utf8_lossy(a))
                .collect();
            let why = format!("SEED={seed} round {round}, after {shown:?}");
            stream = connect(addr, &why);
            let ping = [b"PING".to_vec()];
            // A server that stopped answers nobody.
            stream.set_read_timeout(Some(BUSY)).unwrap();
            assert!(answered(&mut stream, &ping), "{why}");
            stream.set_read_timeout(Some(PATIENCE)).unwrap();
        }

        last = args;
    }
}
