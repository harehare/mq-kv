//! Whatever a key holds, `RESTORE` makes the same of what `DUMP` gave.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;
use proptest::collection::vec;
use proptest::prelude::*;

type Bytes = Vec<u8>;

fn run(db: &mut Db, args: &[&[u8]]) -> Reply {
    let args: Vec<Bytes> = args.iter().map(|a| a.to_vec()).collect();
    command::execute(&mut Context::new(db, 1, &mut Log::default()), &args)
}

/// Mostly short, at times over the lengths where the encoding changes, and at
/// times a number, which is held as one.
fn item() -> impl Strategy<Value = Bytes> {
    prop_oneof![
        6 => vec(any::<u8>(), 0..12),
        1 => vec(any::<u8>(), 60..140),
        3 => any::<i64>().prop_map(|n| n.to_string().into_bytes()),
    ]
}

/// A command that fills the key `k`, and one that reads all of it.
fn filled() -> impl Strategy<Value = (Vec<Bytes>, &'static [&'static str])> {
    let command = |name: &str, items: Vec<Bytes>| {
        let mut args = vec![name.as_bytes().to_vec(), b"k".to_vec()];
        args.extend(items);
        args
    };
    // Over the size up to which they are packed, at times.
    let items = || vec(item(), 1..300);
    let pairs = vec((item(), item()), 1..200);
    let scored = vec((-1000_i32..1000, item()), 1..200);

    prop_oneof![
        item().prop_map(move |v| (command("SET", vec![v]), &["GET", "k"][..])),
        items().prop_map(move |v| (command("RPUSH", v), &["LRANGE", "k", "0", "-1"][..])),
        items().prop_map(move |v| (command("SADD", v), &["SMEMBERS", "k"][..])),
        pairs.prop_map(move |v| {
            let v = v.into_iter().flat_map(|(field, value)| [field, value]);
            (command("HSET", v.collect()), &["HGETALL", "k"][..])
        }),
        scored.prop_map(move |v| {
            let score = |n: i32| (f64::from(n) / 4.0).to_string().into_bytes();
            let v = v.into_iter().flat_map(|(n, member)| [score(n), member]);
            let all = &["ZRANGE", "k", "0", "-1", "WITHSCORES"][..];
            (command("ZADD", v.collect()), all)
        }),
    ]
}

/// What `read` gives of `db`, in an order of its own where the value has none.
fn held(db: &mut Db, read: &[&str]) -> Vec<String> {
    let args: Vec<&[u8]> = read.iter().map(|a| a.as_bytes()).collect();
    let (Reply::Array(items) | Reply::Set(items)) = run(db, &args) else {
        return vec![format!("{:?}", run(db, &args))];
    };
    let together = if read[0] == "HGETALL" { 2 } else { 1 };
    let mut items: Vec<_> = items.chunks(together).map(|i| format!("{i:?}")).collect();

    if ["HGETALL", "SMEMBERS"].contains(&read[0]) {
        items.sort();
    }

    items
}

proptest! {
    #[test]
    fn what_was_dumped_comes_back_the_same((fill, read) in filled()) {
        let fill: Vec<&[u8]> = fill.iter().map(Vec::as_slice).collect();
        let (mut from, mut to) = (Db::new(), Db::new());
        let filled = run(&mut from, &fill);
        prop_assert!(!matches!(filled, Reply::Error(_)), "{:?}", filled);

        let Reply::Bulk(payload) = run(&mut from, &[b"DUMP", b"k"]) else {
            panic!("nothing was dumped");
        };
        prop_assert_eq!(run(&mut to, &[b"RESTORE", b"k", b"0", &payload]), Reply::ok());
        prop_assert_eq!(held(&mut to, read), held(&mut from, read));
    }

    #[test]
    fn a_broken_payload_is_refused(value in item(), at in any::<prop::sample::Index>(), by in 1..=255_u8) {
        let mut db = Db::new();
        run(&mut db, &[b"SET", b"k", &value]);

        let Reply::Bulk(mut payload) = run(&mut db, &[b"DUMP", b"k"]) else {
            panic!("nothing was dumped");
        };
        let at = at.index(payload.len());
        payload[at] ^= by;
        let reply = run(&mut db, &[b"RESTORE", b"other", b"0", &payload]);
        prop_assert!(matches!(reply, Reply::Error(_)), "{:?}", reply);
        prop_assert_eq!(run(&mut db, &[b"EXISTS", b"other"]), Reply::Int(0));
    }
}
