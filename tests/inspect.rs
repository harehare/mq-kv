//! `MEMORY USAGE` against what the allocator counted, and that looking into a
//! key does not count as using it.
//!
//! One test, as the count of allocated bytes is the whole process's.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::memory;
use mq_kv::resp::Reply;

fn run(db: &mut Db, now: u64, line: &str) -> Reply {
    let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
    command::execute(&mut Context::new(db, now, &mut Log::default()), &args)
}

fn int(reply: Reply) -> usize {
    match reply {
        Reply::Int(n) => usize::try_from(n).unwrap(),
        other => panic!("{other:?}"),
    }
}

/// The command that adds the i-th part of a value.
type Add = fn(usize) -> String;

#[test]
fn usage_is_near_what_was_allocated_and_asking_is_not_a_use() {
    let cases: [(&str, Add); 8] = [
        ("hash", |i| format!("HSET k field:{i} value:{i}")),
        ("list", |i| format!("RPUSH k element:{i}")),
        ("set", |i| format!("SADD k member:{i}")),
        ("zset", |i| format!("ZADD k {i} member:{i}")),
        ("small list", |i| format!("RPUSH k element:{}", i % 7)),
        ("string", |_| "APPEND k 0123456789".to_string()),
        ("stream", |i| format!("XADD k {}-1 field value:{i}", i + 1)),
        ("long names", |i| format!("SADD k {i:0>100}")),
    ];

    for (name, add) in cases {
        let count = if name == "small list" { 50 } else { 5000 };
        let lines: Vec<String> = (0..count).map(add).collect();
        let mut db = Db::new();
        // The table of slots is made with the first key, for all of them.
        run(&mut db, 1000, "SET other x");
        let before = memory::used();

        for line in &lines {
            run(&mut db, 1000, line);
        }

        let allocated = memory::used() - before;
        let told = int(run(&mut db, 1000, "MEMORY USAGE k SAMPLES 0"));
        let sampled = int(run(&mut db, 1000, "MEMORY USAGE k"));
        println!("{name}: allocated {allocated}, told {told}, from samples {sampled}");

        // The trees of a stream and the empty slots of a key table are not
        // counted exactly, and each allocator rounds up in its own way, which
        // tells most on what is small.
        let near = |n: usize, part: usize| n.abs_diff(allocated) <= (allocated / part).max(128);
        assert!(near(told, 10), "{name}: {told} for {allocated}");
        // A few stand for all, and which ones differs from run to run.
        assert!(
            near(sampled, 5),
            "{name}: {sampled} from samples for {allocated}"
        );
    }

    let mut db = Db::new();
    run(&mut db, 1000, "SET k v");

    for line in ["OBJECT ENCODING k", "OBJECT FREQ k", "MEMORY USAGE k"] {
        run(&mut db, 61_000, line);
    }

    assert_eq!(run(&mut db, 61_000, "OBJECT IDLETIME k"), Reply::Int(60));
    run(&mut db, 61_000, "GET k");
    assert_eq!(run(&mut db, 61_000, "OBJECT IDLETIME k"), Reply::Int(0));
}
