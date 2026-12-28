//! Random commands against the data: none may panic, and replaying what they
//! logged must give the same data. `SEED` picks another run.
use mq_kv::command::{self, Context, Log, Logged, table};
use mq_kv::db::{Databases, Db, DbIndex};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn next(s: &mut u64) -> u64 {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s
}

/// Runs a command as a client in the database `at` would.
fn run(dbs: &mut Databases, at: DbIndex, now: u64, log: &mut Log, args: &[Vec<u8>]) {
    if let Some(spec) = table::lookup(&args[0])
        && spec.accepts(args.len())
    {
        command::run_in(dbs, at, now, log, spec.command, args);
    }
}

fn text(c: &[Vec<u8>]) -> String {
    c.iter()
        .map(|a| format!("{:?}", String::from_utf8_lossy(a)))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Every live key and what it holds, in a form that does not depend on order.
fn state(db: &mut Db, now: u64) -> BTreeMap<String, String> {
    let mut log = Log::default();
    let mut run = |db: &mut Db, parts: &[&[u8]]| {
        let args: Vec<Vec<u8>> = parts.iter().map(|p| p.to_vec()).collect();
        command::execute(&mut Context::new(db, now, &mut log), &args)
    };
    let keys: Vec<Vec<u8>> = db.dict.iter().map(|(k, _)| k.to_vec()).collect();
    let mut out = BTreeMap::new();
    for k in keys {
        let kind = format!("{:?}", run(db, &[b"TYPE", &k]));
        if kind.contains("none") {
            continue;
        }
        let ttl = db.expiry(&k[..]);
        let value = if kind.contains("string") {
            match run(db, &[b"GET", &k]) {
                // A HyperLogLog keeps the count `PFCOUNT` last worked out, which
                // is not logged: whoever replays can work it out too.
                mq_kv::resp::Reply::Bulk(mut bytes)
                    if bytes.starts_with(b"HYLL") && bytes.len() >= 16 =>
                {
                    bytes[8..16].fill(0);
                    format!("{bytes:?}")
                }
                other => format!("{other:?}"),
            }
        } else if kind.contains("list") {
            format!("{:?}", run(db, &[b"LRANGE", &k, b"0", b"-1"]))
        } else if kind.contains("zset") {
            format!(
                "{:?}",
                run(db, &[b"ZRANGE", &k, b"0", b"-1", b"WITHSCORES"])
            )
        } else if kind.contains("set") {
            match run(db, &[b"SMEMBERS", &k]) {
                mq_kv::resp::Reply::Array(items) => {
                    let mut all: Vec<String> = items.iter().map(|i| format!("{i:?}")).collect();
                    all.sort();
                    all.join(",")
                }
                other => format!("{other:?}"),
            }
        } else if kind.contains("pathhash") {
            let paths = run(db, &[b"PHPATHSCAN", &k, b"0", b"COUNT", b"100000"]);
            let mut all = vec![format!("{paths:?}")];
            if let mq_kv::resp::Reply::Array(scanned) = &paths
                && let Some(mq_kv::resp::Reply::Array(paths)) = scanned.get(1)
            {
                for path in paths {
                    let mq_kv::resp::Reply::Bulk(path) = path else {
                        continue;
                    };
                    if let mq_kv::resp::Reply::Map(items) = run(db, &[b"PHGETALL", &k, path]) {
                        let mut fields: Vec<String> =
                            items.chunks(2).map(|c| format!("{c:?}")).collect();
                        fields.sort();
                        all.push(fields.join(","));
                    }
                }
            }
            all.join(" ")
        } else if kind.contains("hash") {
            match run(db, &[b"HGETALL", &k]) {
                mq_kv::resp::Reply::Map(items) | mq_kv::resp::Reply::Array(items) => {
                    let mut all: Vec<String> = items
                        .chunks(2)
                        .map(|c| {
                            let field = match &c[0] {
                                mq_kv::resp::Reply::Bulk(b) => b.clone(),
                                _ => Vec::new(),
                            };
                            let ttl = run(db, &[b"HPEXPIRETIME", &k, b"FIELDS", b"1", &field]);
                            format!("{c:?}{ttl:?}")
                        })
                        .collect();
                    all.sort();
                    all.join(",")
                }
                other => format!("{other:?}"),
            }
        } else if kind.contains("stream") {
            format!(
                "{:?} {:?} {:?}",
                run(db, &[b"XRANGE", &k, b"-", b"+"]),
                run(db, &[b"XINFO", b"STREAM", &k]),
                run(db, &[b"XINFO", b"GROUPS", &k])
            )
        } else if kind.contains("markdown") {
            format!("{:?}", run(db, &[b"MD.GET", &k]))
        } else {
            format!(
                "{:?}",
                run(
                    db,
                    &[b"MEM.SEARCH", &k, b"", b"WITHIDS", b"BUDGET", b"100000"]
                )
            )
        };
        out.insert(
            String::from_utf8_lossy(&k).into_owned(),
            format!("{kind} {value} ttl={ttl:?}"),
        );
    }
    out
}

#[test]
fn the_log_replays_to_the_same_data() {
    let pool: &[&str] = &[
        "s",
        "n",
        "h",
        "l",
        "se",
        "z",
        "st",
        "md",
        "mem",
        "g",
        "hl",
        "nokey",
        "ph",
        "WITHSUBPATHS",
        "PREFIX",
        "f",
        "g1",
        "c1",
        "0",
        "1",
        "2",
        "3",
        "-1",
        "-2",
        "10",
        "100",
        "65",
        "4294967296",
        "9223372036854775807",
        "-9223372036854775808",
        "18446744073709551615",
        "9223372036854775",
        "1.5",
        "-0",
        "inf",
        "-inf",
        "nan",
        "1e308",
        "",
        "*",
        "[",
        "(1",
        "[a",
        "-",
        "+",
        "$",
        ">",
        "~",
        "=",
        "0-0",
        "1-1",
        "0-1",
        "18446744073709551615-18446744073709551615",
        "#0",
        "u8",
        "i64",
        "u63",
        "NX",
        "XX",
        "GT",
        "LT",
        "CH",
        "INCR",
        "EX",
        "PX",
        "EXAT",
        "PXAT",
        "KEEPTTL",
        "GET",
        "LIMIT",
        "COUNT",
        "MATCH",
        "TYPE",
        "BY",
        "ASC",
        "DESC",
        "ALPHA",
        "STORE",
        "STOREDIST",
        "WITHSCORES",
        "WITHSCORE",
        "WITHVALUES",
        "WITHCOORD",
        "WITHDIST",
        "WITHHASH",
        "REV",
        "BYSCORE",
        "BYLEX",
        "BYBOX",
        "BYRADIUS",
        "FROMMEMBER",
        "FROMLONLAT",
        "ANY",
        "m",
        "km",
        "FIELDS",
        "FNX",
        "FXX",
        "PERSIST",
        "MAXLEN",
        "MINID",
        "NOMKSTREAM",
        "STREAMS",
        "GROUP",
        "CREATE",
        "SETID",
        "DESTROY",
        "CREATECONSUMER",
        "DELCONSUMER",
        "MKSTREAM",
        "NOACK",
        "IDLE",
        "RETRYCOUNT",
        "FORCE",
        "JUSTID",
        "ENTRIESREAD",
        "ENTRIESADDED",
        "MAXDELETEDID",
        "ENCODING",
        "FREQ",
        "IDLETIME",
        "USAGE",
        "SAMPLES",
        "STREAM",
        "FULL",
        "GROUPS",
        "CONSUMERS",
        "SET",
        "OVERFLOW",
        "SAT",
        "WRAP",
        "FAIL",
        "INCRBY",
        "AND",
        "OR",
        "XOR",
        "NOT",
        "DIFF",
        "ONE",
        "BYTE",
        "BIT",
        "LEFT",
        "RIGHT",
        "BEFORE",
        "AFTER",
        "LEN",
        "IDX",
        "WITHMATCHLEN",
        "MINMATCHLEN",
        "IFEQ",
        "IFNE",
        "IFDEQ",
        "BYINT",
        "BYFLOAT",
        "UBOUND",
        "LBOUND",
        "SATURATE",
        "ENX",
        "WEIGHTS",
        "AGGREGATE",
        "SUM",
        "MIN",
        "MAX",
        "IMPORTANCE",
        "TTL",
        "TAG",
        "BUDGET",
        "WITHIDS",
        "REPLACE",
        "ABSTTL",
        "DB",
        "BLOCK",
        "ACKED",
        "DELREF",
        "KEEPREF",
        "IDS",
        "15.0",
        "37.5",
        "180",
        "-85.06",
        "# a\n## b",
        ".h2",
        "LOAD",
        "LIST",
        "DELETE",
        "FLUSH",
        "#!lua name=a\n",
        "WITHCODE",
    ];
    let setup = [
        "SET s hello",
        "SET n 5",
        "HSET h a 1 b 2",
        "RPUSH l a b c",
        "SADD se 1 2 x",
        "ZADD z 1 a 2 b",
        "XADD st 1-1 f v",
        "XGROUP CREATE st g1 0",
        "MD.SET md #",
        "MEM.ADD mem note",
        "GEOADD g 13.3 38.1 a 15.0 37.5 b",
        "PFADD hl a b c",
        "PHMSET ph f FIELDS 1 a 1 fg FIELDS 1 b 2",
    ];
    let seed: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let mut rng = seed.wrapping_mul(0x9e3779b97f4a7c15) | 1;
    let mut failures: BTreeMap<String, String> = BTreeMap::new();
    for round in 0..400 {
        let mut dbs = Databases::default();
        let mut log = Log::recording();
        let mut logged: Vec<Logged> = Vec::new();
        // A few databases, so that commands meet one another's keys.
        let mut at = DbIndex::FIRST;
        let mut last = 1_000_000;
        for c in setup {
            let args: Vec<Vec<u8>> = c.split(' ').map(|a| a.into()).collect();
            run(&mut dbs, at, 1_000_000, &mut log, &args);
        }
        logged.extend(log.take());
        for step in 0..300 {
            let spec = &table::COMMANDS[(next(&mut rng) as usize) % table::COMMANDS.len()];
            let base = spec.arity().unsigned_abs() as usize;
            let len = if spec.arity() > 0 {
                base
            } else {
                base + (next(&mut rng) % 7) as usize
            };
            let mut args: Vec<Vec<u8>> = vec![spec.name.into()];
            for _ in 1..len {
                args.push(pool[(next(&mut rng) as usize) % pool.len()].into());
            }
            let now = 1_000_000 + round * 1000 + step;
            if next(&mut rng).is_multiple_of(10) {
                at = DbIndex::new((next(&mut rng) % 3) as i64).unwrap();
            }

            let ran = catch_unwind(AssertUnwindSafe(|| {
                run(&mut dbs, at, now, &mut log, &args);
            }));
            if ran.is_err() {
                failures
                    .entry(spec.name.into())
                    .or_insert_with(|| text(&args));
                break;
            }
            last = now;
            logged.extend(log.take());
        }
        {
            let mut again = Databases::default();
            let mut unused = Log::default();
            for c in &logged {
                let reply = command::replay(&mut again, &mut unused, c);
                if let mq_kv::resp::Reply::Error(e) = reply {
                    let name = String::from_utf8_lossy(&c.args[0]).into_owned();
                    failures
                        .entry(format!("replay-error {name}"))
                        .or_insert(format!("{e}: db {} {}", c.db, text(&c.args)));
                }
            }
            for index in DbIndex::all() {
                let a = state(&mut dbs[index], last);
                let b = state(&mut again[index], last);
                if a == b {
                    continue;
                }
                let diff = a
                    .iter()
                    .find(|(k, v)| b.get(*k) != Some(v))
                    .map(|(k, v)| (k.clone(), v.clone(), b.get(k).cloned()))
                    .or_else(|| {
                        b.iter()
                            .find(|(k, _)| !a.contains_key(*k))
                            .map(|(k, v)| (k.clone(), "missing".into(), Some(v.clone())))
                    });
                if let Some((key, live, replayed)) = diff {
                    let kind = live.split(' ').next().unwrap_or("").to_string();
                    let about: Vec<String> = logged
                        .iter()
                        .filter(|c| c.args.iter().skip(1).any(|a| a == key.as_bytes()))
                        .map(|c| format!("db {}: {}", c.db, text(&c.args)))
                        .collect();
                    failures.entry(format!("diverged {kind}")).or_insert(format!("seed round {round} db {index} key {key}\n live {live}\n replayed {replayed:?}\n log {about:#?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "seed {seed}: {failures:#?}");
}

#[test]
fn what_is_loaded_is_not_taken_for_old() {
    let mut dbs = Databases::default();
    let args = [b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()];
    let logged = Logged::first(args.to_vec());
    command::replay(&mut dbs, &mut Log::default(), &logged);
    let access = dbs[DbIndex::FIRST].dict.peek(b"k").unwrap().access;
    assert!(access.idle_seconds(mq_kv::db::now_ms()) < 60);
}
