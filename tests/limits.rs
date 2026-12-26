//! A short request must not make a reply that takes all the memory.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;
use mq_kv::server::Config;

mod common;

const MIB: usize = 1024 * 1024;

fn run(db: &mut Db, args: &[&str]) -> Reply {
    let args: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
    let mut log = Log::default();
    let mut ctx = Context::new(db, 1_000_000, &mut log);
    let spec = mq_kv::command::table::classify(&args).unwrap();
    command::run(&mut ctx, spec.command, &args)
}

#[test]
fn one_value_cannot_be_gathered_without_end() {
    let mut db = Db::new();
    let big = "x".repeat(8 * MIB);
    run(&mut db, &["SET", "k", &big]);
    run(&mut db, &["HSET", "h", "f", &big]);
    run(&mut db, &["SADD", "s", &big]);
    run(&mut db, &["ZADD", "z", "1", &big]);
    run(&mut db, &["XADD", "x", "1-1", "f", &big]);
    run(&mut db, &["RPUSH", "l", "k"]);
    run(&mut db, &["RPUSH", "l", "k"]);

    let repeat = |head: &[&'static str], word: &'static str| {
        let mut args = head.to_vec();
        args.extend([word; 40]);
        args
    };
    let mut xread = repeat(&["XREAD", "STREAMS"], "x");
    xread.extend(["0"; 40]);
    let mut sort = vec!["SORT", "l", "BY", "nosort"];
    sort.extend(["GET", "*"].repeat(20));

    for args in [
        repeat(&["MGET"], "k"),
        repeat(&["HMGET", "h"], "f"),
        vec!["SRANDMEMBER", "s", "-40"],
        vec!["HRANDFIELD", "h", "-40", "WITHVALUES"],
        vec!["ZRANDMEMBER", "z", "-40"],
        xread,
        sort,
    ] {
        let reply = run(&mut db, &args);
        assert_eq!(
            reply,
            Reply::Error("ERR reply is too large".into()),
            "{}",
            args[0]
        );
    }

    // Under the limit, all of it comes.
    let Reply::Array(values) = run(&mut db, &["MGET", "k", "k"]) else {
        panic!("MGET did not reply");
    };
    assert_eq!(values.len(), 2);
}

#[test]
fn a_transaction_runs_all_but_keeps_only_what_fits() {
    let addr = common::start(Config::default);
    let mut client = common::Client::new(addr);
    client.run(&format!("SET k {}", "x".repeat(8 * MIB)));
    assert_eq!(client.run("MULTI"), "+OK");

    for _ in 0..40 {
        assert_eq!(client.run("GET k"), "+QUEUED");
    }

    assert_eq!(client.run("INCR n"), "+QUEUED");
    let replies = client.run("EXEC");
    assert!(replies.contains("-ERR reply is too large"));
    // The write after them ran, and says so.
    assert!(
        replies.ends_with(" :1]"),
        "{}",
        &replies[replies.len() - 40..]
    );
    assert_eq!(client.run("PING"), "+PONG");
}

/// Reading it from the start each time more came took time by the square.
#[test]
fn a_command_of_many_arguments_is_read_once() {
    let addr = common::start(Config::default);
    let mut client = common::Client::new(addr);
    let pairs = 250_000;
    let mut command = format!("*{}\r\n$4\r\nMSET\r\n", 2 * pairs + 1);
    command.push_str(&"$1\r\nk\r\n$1\r\nv\r\n".repeat(pairs));

    let begun = std::time::Instant::now();
    client.write(command.as_bytes());
    assert_eq!(client.read(), "+OK");
    let all = begun.elapsed();

    // The same in a hundred commands, which are read once in any case.
    let part = pairs / 100;
    let mut parts = format!("*{}\r\n$4\r\nMSET\r\n", 2 * part + 1);
    parts.push_str(&"$1\r\nk\r\n$1\r\nv\r\n".repeat(part));
    let begun = std::time::Instant::now();
    client.write(parts.repeat(100).as_bytes());

    for _ in 0..100 {
        assert_eq!(client.read(), "+OK");
    }

    let split = begun.elapsed();
    assert!(all < split * 5, "{all:?}, but {split:?} in parts");
}
