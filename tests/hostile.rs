//! Data from outside that is broken or made to do harm: payloads of `RESTORE`
//! and logs. `SEED` picks another run, and `ROUNDS` how long it is.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;

use aws_lc_rs::digest;
use mq_kv::aof::{self, Aof, Fix, Fsync};
use mq_kv::command::{self, Log, Logged, table};
use mq_kv::db::{Databases, DbIndex};
use mq_kv::resp::{Reply, encode_command};

const NOW: u64 = 1_800_000_000_000;

type Command = Vec<Vec<u8>>;

struct Random(u64);

impl Random {
    fn new() -> Self {
        Self(number("SEED", 1))
    }

    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn of<'a, T>(&mut self, all: &'a [T]) -> &'a T {
        &all[self.below(all.len())]
    }
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().expect("a number"))
}

fn split(line: &str) -> Command {
    line.split(' ').map(|a| a.as_bytes().to_vec()).collect()
}

/// Runs one as a client would.
fn run(dbs: &mut Databases, args: &[Vec<u8>]) -> Reply {
    let spec = table::lookup(&args[0]).expect("a command");
    let mut log = Log::default();
    command::run_in(dbs, DbIndex::FIRST, NOW, &mut log, spec.command, args)
}

/// What each of a few keys holds.
fn dumps(dbs: &mut Databases) -> Vec<(DbIndex, Vec<u8>, String)> {
    let mut keys: Vec<(DbIndex, Vec<u8>)> = Vec::new();

    for (at, db) in dbs.iter() {
        keys.extend(db.dict.iter().map(|(key, _)| (at, key.to_vec())));
    }

    keys.sort();
    let mut log = Log::default();
    let dump = table::lookup(b"DUMP").expect("a command").command;
    keys.into_iter()
        .map(|(at, key)| {
            let args = [b"DUMP".to_vec(), key.clone()];
            let held = command::run_in(dbs, at, NOW, &mut log, dump, &args);
            (at, key, format!("{held:?}"))
        })
        .collect()
}

/// Commands that build a value of each type.
const VALUES: [&[&str]; 8] = [
    &["SET k hello"],
    &[
        "HSET k a 1 b 2 c 3",
        "HPEXPIREAT k 1900000000000 FIELDS 1 a",
    ],
    &["RPUSH k a b 3 4"],
    &["SADD k 1 2 3", "SADD k x"],
    &["ZADD k 1.5 a -2 b inf c"],
    &[
        "XADD k 1-1 f v",
        "XADD k 5-0 f v g w",
        "XSETID k 9-9 ENTRIESADDED 7 MAXDELETEDID 4-0",
        "XGROUP CREATE k g 5-0 ENTRIESREAD 2",
        "XGROUP CREATECONSUMER k g me",
        "XCLAIM k g me 0 1-1 TIME 1700000000000 RETRYCOUNT 3 FORCE JUSTID",
        "XDEL k 5-0",
    ],
    &["MD.SET k #\u{3000}T"],
    &["PFADD k a b c"],
];

const ODD: [&str; 38] = [
    "",
    "0",
    "-1",
    "1",
    "9223372036854775807",
    "-9223372036854775808",
    "18446744073709551615",
    "18446744073709551616",
    "9223372036854775",
    "1e308",
    "-inf",
    "nan",
    "0-0",
    "18446744073709551615-18446744073709551615",
    "0-1",
    "*",
    "$",
    ">",
    "-",
    "+",
    "=",
    "~",
    "NX",
    "XX",
    "GT",
    "INCR",
    "MAXLEN",
    "MINID",
    "LIMIT",
    "FIELDS",
    "FORCE",
    "JUSTID",
    "LASTID",
    "k",
    "other",
    "ENTRIESADDED",
    "\u{0}",
    "\r\n",
];

fn change(random: &mut Random, commands: &mut Vec<Command>) {
    let at = random.below(commands.len());

    match random.below(8) {
        0 => {
            commands.remove(at);
        }
        1 => {
            let to = random.below(commands.len());
            commands.swap(at, to);
        }
        2 => {
            let again = commands[at].clone();
            commands.push(again);
        }
        // One for another type.
        3 => {
            let other = random.of(&VALUES);
            commands.push(split(random.of(other)));
        }
        4 => {
            let arg = random.below(commands[at].len());
            commands[at].remove(arg);
        }
        5 => {
            let arg = random.below(commands[at].len()) + 1;
            commands[at].insert(arg, random.of(&ODD).as_bytes().to_vec());
        }
        _ => {
            let arg = random.below(commands[at].len());
            commands[at][arg] = random.of(&ODD).as_bytes().to_vec();
        }
    }

    commands.retain(|c| !c.is_empty());
}

fn payload(commands: &[Command]) -> Vec<u8> {
    let mut out = b"MQKV\x01".to_vec();
    commands.iter().for_each(|c| encode_command(c, &mut out));
    let sum = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, &out);
    out.extend_from_slice(sum.as_ref());
    out
}

fn restore(key: &str, payload: Vec<u8>) -> Command {
    vec![b"RESTORE".to_vec(), key.into(), b"0".to_vec(), payload]
}

#[test]
fn a_made_up_payload_does_no_harm() {
    let mut random = Random::new();
    let mut taken = 0;

    for round in 0..number("ROUNDS", 4000) {
        let mut commands: Vec<Command> = random.of(&VALUES).iter().map(|c| split(c)).collect();

        for _ in 0..random.below(4) {
            if !commands.is_empty() {
                change(&mut random, &mut commands);
            }
        }

        let told = || {
            let line = |c: &Command| {
                c.iter()
                    .map(|a| a.escape_ascii().to_string() + " ")
                    .collect()
            };
            format!(
                "{round}: {:?}",
                commands.iter().map(line).collect::<Vec<String>>()
            )
        };
        let mut dbs = Databases::default();
        run(&mut dbs, &split("SET other kept"));
        let payload = payload(&commands);
        let result = catch_unwind(AssertUnwindSafe(|| run(&mut dbs, &restore("new", payload))));
        let reply = result.unwrap_or_else(|_| panic!("panicked on {}", told()));
        assert_eq!(
            run(&mut dbs, &split("GET other")),
            Reply::Bulk(b"kept".into()),
            "{}",
            told()
        );

        if matches!(reply, Reply::Error(_)) {
            assert_eq!(dumps(&mut dbs).len(), 1, "{}", told());
            continue;
        }

        // What was let in has to be written and read like anything else.
        taken += 1;
        let Reply::Bulk(first) = run(&mut dbs, &split("DUMP new")) else {
            panic!("nothing to dump: {}", told());
        };
        let again = run(&mut dbs, &restore("copy", first.clone()));
        assert!(!matches!(again, Reply::Error(_)), "{again:?} {}", told());
        assert_eq!(
            run(&mut dbs, &split("DUMP copy")),
            Reply::Bulk(first),
            "{}",
            told()
        );
    }

    assert!(taken > 0);
}

struct TempLog(PathBuf);

impl TempLog {
    fn new(name: &str) -> Self {
        Self(std::env::temp_dir().join(format!("mq-kv-hostile-{name}-{}", std::process::id())))
    }

    fn open(&self) -> std::io::Result<Databases> {
        let mut dbs = Databases::default();
        Aof::open(&self.0, Fsync::No, &mut dbs).map(|_| dbs)
    }
}

impl Drop for TempLog {
    fn drop(&mut self) {
        for suffix in ["", ".lock", ".damaged"] {
            let mut path = self.0.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

#[test]
fn a_broken_log_is_refused_or_read_the_same_twice() {
    let mut random = Random::new();
    let mut log = Vec::new();

    for (n, value) in VALUES.iter().enumerate() {
        for line in *value {
            let mut command = split(&line.replacen(" k", &format!(" k{n}"), 1));

            if n == 3 {
                command.splice(0..0, split("INDB 3"));
            }

            encode_command(&command, &mut log);
        }

        if n % 3 == 0 {
            for line in ["MULTI", "INCR n", "RPUSH l x", "EXEC"] {
                encode_command(&split(line), &mut log);
            }
        }
    }

    let file = TempLog::new("log");
    std::fs::write(&file.0, &log).unwrap();
    let whole = dumps(&mut file.open().expect("nothing is wrong with it"));
    assert_eq!(whole.len(), VALUES.len() + 2);
    let (mut refused, mut read) = (0, 0);

    for round in 0..number("ROUNDS", 1500) {
        let mut broken = log.clone();
        let mut done = Vec::new();

        for _ in 0..=random.below(2) {
            let at = random.below(broken.len());
            let byte = *random.of(b"0123456789*$\r\n-\0\xffA ");
            done.push((at, byte));

            match random.below(4) {
                0 => {
                    broken.remove(at);
                }
                1 => broken.insert(at, byte),
                _ => broken[at] = byte,
            }
        }

        std::fs::write(&file.0, &broken).unwrap();
        let first = catch_unwind(AssertUnwindSafe(|| file.open()));

        match first.unwrap_or_else(|_| panic!("panicked in round {round} on {done:?}")) {
            Ok(mut dbs) => {
                read += 1;
                let mut again = file
                    .open()
                    .unwrap_or_else(|e| panic!("{round} {done:?}: {e}"));
                assert_eq!(dumps(&mut dbs), dumps(&mut again), "{round} {done:?}");
            }
            Err(_) => refused += 1,
        }
    }

    println!("{read} read, {refused} refused");
    assert!(read > 0 && refused > 0);
}

#[test]
fn no_changed_byte_of_a_log_with_checksums_is_missed() {
    let mut random = Random::new();
    let file = TempLog::new("sums");
    let mut log = Vec::new();

    for n in 0..200 {
        let line = format!("SET key:{n} {}", "v".repeat(random.below(60)));
        encode_command(&split(&line), &mut log);

        if n % 10 == 0 {
            for line in ["MULTI", "INCR n", "RPUSH l x", "EXEC"] {
                encode_command(&split(line), &mut log);
            }
        }
    }

    // One from before there were checksums, which goes on being used.
    std::fs::write(&file.0, &log).unwrap();
    let mut dbs = Databases::default();
    let mut aof = Aof::open(&file.0, Fsync::No, &mut dbs).unwrap();

    for n in 0..100 {
        aof.append(&Logged::first(split(&format!("SET late:{n} {n}"))));
        aof.commit().unwrap();
    }

    aof.sync().unwrap();
    drop(aof);
    let sealed = std::fs::read(&file.0).unwrap();
    let sums = sealed.windows(8).filter(|w| w == b"CHECKSUM").count();
    assert_eq!(sums, 2, "one after the old part, one at the end");
    let whole = dumps(&mut file.open().unwrap());
    assert_eq!(whole.len(), 302);

    for round in 0..number("ROUNDS", 600) {
        let mut broken = sealed.clone();
        let at = random.below(broken.len());

        match random.below(4) {
            0 => {
                broken.remove(at);
            }
            1 => broken.insert(at, *random.of(b"019*$\r\nvx")),
            _ => broken[at] ^= 1 << random.below(8),
        }

        if broken == sealed {
            continue;
        }

        std::fs::write(&file.0, &broken).unwrap();

        // Only in the last checksum may it seem that a crash cut it short.
        if let Ok(mut dbs) = file.open() {
            assert_eq!(dumps(&mut dbs), whole, "round {round} at {at}");
            assert!(at >= sealed.len() - 32, "round {round} at {at}");
        }
    }

    // A whole part that is gone, or there twice.
    let command = b"*3\r\n$3\r\nSET\r\n$6\r\nlate:5";
    let at = sealed
        .windows(command.len())
        .position(|w| w == command)
        .unwrap();
    let length = command.len() + b"\r\n$1\r\n5\r\n".len();
    let twice = [&sealed[..at + length], &sealed[at..]].concat();
    let gone = [&sealed[..at], &sealed[at + length..]].concat();

    for broken in [twice, gone] {
        std::fs::write(&file.0, &broken).unwrap();
        let error = file.open().err().expect("it is noticed").to_string();
        assert!(error.contains("next checksum was changed"), "{error}");
    }
}

#[test]
fn a_log_is_the_same_however_often_it_is_opened() {
    let mut random = Random::new();
    let file = TempLog::new("often");
    let mut wanted = Vec::new();

    for turn in 0..60 {
        let before = std::fs::read(&file.0).unwrap_or_default();
        let mut dbs = Databases::default();
        let opened = Aof::open(&file.0, Fsync::No, &mut dbs);
        let mut aof = opened.unwrap_or_else(|e| panic!("turn {turn}: {e}"));
        assert_eq!(dumps(&mut dbs), wanted, "turn {turn}");
        // Nothing is wrong with its end.
        assert!(std::fs::read(&file.0).unwrap() == before, "turn {turn}");

        for n in 0..random.below(3) {
            let value = "v".repeat(*random.of(&[1, 100, 3000, 5000]));
            let logged = Logged::first(split(&format!("SET key:{turn}:{n} {value}")));
            command::replay(&mut dbs, &mut Log::default(), &logged);
            aof.append(&logged);
            aof.commit().unwrap();
        }

        if random.below(4) == 0 {
            aof.start_rewrite(&dbs, 0);

            while aof.is_rewriting() {
                aof.finish_rewrite().unwrap();
            }
        }

        // Or else it was killed.
        if random.below(2) == 0 {
            aof.sync().unwrap();
        }

        wanted = dumps(&mut dbs);
    }

    assert!(wanted.len() > 20);
}

#[test]
fn a_damaged_log_can_be_mended() {
    let mut random = Random::new();
    let file = TempLog::new("mend");
    let kept = file.0.with_file_name(format!(
        "{}.damaged",
        file.0.file_name().unwrap().to_str().unwrap()
    ));
    let mut aof = Aof::open(&file.0, Fsync::No, &mut Databases::default()).unwrap();

    for n in 0..150 {
        for line in [
            "MULTI",
            "INCR n",
            "EXEC",
            &format!("SET key:{n:03} {}", "v".repeat(90)),
        ] {
            aof.append(&Logged::first(split(line)));
        }

        aof.commit().unwrap();
    }

    aof.sync().unwrap();
    drop(aof);
    let sealed = std::fs::read(&file.0).unwrap();
    let whole = dumps(&mut file.open().unwrap());
    let report = aof::check(&file.0).unwrap();
    assert!(report.damage.is_none() && report.good == report.size);
    assert_eq!((report.commands, report.keys), (600, 151));
    assert_eq!(aof::fix(&file.0, Fix::Cut).unwrap(), None);
    assert!(!kept.exists());
    let (mut cut, mut all) = (0, 0);

    for round in 0..number("ROUNDS", 60) {
        let mut broken = sealed.clone();
        let at = random.below(broken.len());
        broken[at] = broken[at].wrapping_add(1 + random.below(255) as u8);
        std::fs::write(&file.0, &broken).unwrap();
        let report = aof::check(&file.0).unwrap();
        assert!(std::fs::read(&file.0).unwrap() == broken, "it only looks");
        let how = *random.of(&[Fix::Cut, Fix::Keep]);

        if how == Fix::Keep && report.damage.is_some() && !report.readable {
            assert!(aof::fix(&file.0, how).is_err());
            assert!(std::fs::read(&file.0).unwrap() == broken && !kept.exists());
            continue;
        }

        assert!(aof::fix(&file.0, how).unwrap().is_some());
        assert!(std::fs::read(&kept).unwrap() == broken);
        // Not in place of the one before.
        std::fs::write(&file.0, &broken).unwrap();
        assert!(aof::fix(&file.0, how).is_err());
        std::fs::remove_file(&kept).unwrap();
        aof::fix(&file.0, how).unwrap();
        std::fs::remove_file(&kept).unwrap();

        let after = aof::check(&file.0).unwrap();
        assert!(
            after.damage.is_none() && after.good == after.size,
            "{round}"
        );
        let held = dumps(&mut file.open().unwrap());

        if how == Fix::Cut {
            cut += 1;
            assert_eq!((after.size, after.keys), (report.good, held.len()));
            // What is left is as it was, but for what counts on.
            let wrong = held.iter().filter(|k| k.1 != b"n" && !whole.contains(k));
            assert_eq!(wrong.count(), 0, "round {round} at {at}");
        } else {
            all += 1;
            // One value or one name, which may have been that of the counter.
            let wrong = whole.iter().filter(|k| !held.contains(k)).count();
            assert!(wrong <= 2, "round {round} at {at}: {wrong}");
        }
    }

    println!("{cut} cut, {all} kept");
    assert!(cut > 0 && all > 0);
}
