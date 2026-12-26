//! Members picked at random, from collections small enough to be packed and
//! large enough to be tables.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;
use std::collections::HashMap;

fn run(db: &mut Db, command: &str) -> Vec<String> {
    let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.into()).collect();
    let mut log = Log::default();
    let reply = command::execute(&mut Context::new(db, 1_000, &mut log), &args);

    match reply {
        Reply::Array(items) | Reply::Set(items) => items.iter().map(text).collect(),
        other => vec![text(&other)],
    }
}

fn text(reply: &Reply) -> String {
    match reply {
        Reply::Bulk(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        other => format!("{other:?}"),
    }
}

/// A set, a hash, a sorted set and a set of integers, each of `len` members.
fn filled(len: usize) -> Db {
    let mut db = Db::new();

    for i in 0..len {
        run(&mut db, &format!("SADD set m{i}"));
        run(&mut db, &format!("SADD ints {i}"));
        run(&mut db, &format!("HSET hash m{i} v"));
        run(&mut db, &format!("ZADD zset {i} m{i}"));
    }

    db
}

const PICKS: [(&str, &str); 4] = [
    ("SRANDMEMBER", "set"),
    ("SRANDMEMBER", "ints"),
    ("HRANDFIELD", "hash"),
    ("ZRANDMEMBER", "zset"),
];

#[test]
fn every_member_is_as_likely() {
    for len in [10, 700] {
        let mut db = filled(len);
        let each = 200;

        for (command, key) in PICKS {
            let mut seen: HashMap<String, usize> = HashMap::new();

            for _ in 0..len * each {
                *seen
                    .entry(run(&mut db, &format!("{command} {key}")).remove(0))
                    .or_default() += 1;
            }

            assert_eq!(seen.len(), len, "{command} {key}");
            // Some 7 standard deviations either way.
            assert!(
                seen.values().all(|&n| n > each / 2 && n < each * 3 / 2),
                "{command} {key}: {:?} to {:?}",
                seen.values().min(),
                seen.values().max(),
            );
        }
    }
}

#[test]
fn a_count_picks_different_members_and_a_negative_one_may_repeat() {
    for len in [10, 700] {
        let mut db = filled(len);

        for (command, key) in PICKS {
            for count in [1, len / 4, len / 2, len, len + 5] {
                let mut picked = run(&mut db, &format!("{command} {key} {count}"));
                picked.sort();
                picked.dedup();
                assert_eq!(picked.len(), count.min(len), "{command} {key} {count}");
            }

            let repeated = run(&mut db, &format!("{command} {key} -{}", len * 2));
            assert_eq!(repeated.len(), len * 2, "{command} {key}");
        }

        for key in ["set", "ints"] {
            let mut popped = run(&mut db, &format!("SPOP {key} {}", len / 2));

            while popped.len() < len {
                popped.extend(run(&mut db, &format!("SPOP {key}")));
            }

            popped.sort();
            popped.dedup();
            assert_eq!(popped.len(), len, "SPOP {key}");
            assert_eq!(run(&mut db, &format!("EXISTS {key}")), ["Int(0)"]);
        }
    }
}

#[test]
fn unlink_removes_large_and_small_values_at_once() {
    let mut db = filled(5_000);
    run(&mut db, "SET s v");
    assert_eq!(run(&mut db, "UNLINK set hash zset ints s none"), ["Int(5)"]);
    assert_eq!(run(&mut db, "DBSIZE"), ["Int(0)"]);
}
