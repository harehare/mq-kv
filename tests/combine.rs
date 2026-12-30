//! Unions and the like reply in the order of the sorted set they would store.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;

fn run(db: &mut Db, command: &str) -> Reply {
    let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.into()).collect();
    let mut log = Log::default();
    command::execute(&mut Context::new(db, 1_000, &mut log), &args)
}

#[test]
fn a_reply_is_in_the_order_of_what_would_be_stored() {
    let mut db = Db::new();
    // Ties by name, both zeros, both infinities.
    run(&mut db, "ZADD a 0 b -0 d 1 c 1 a -inf low 2.5 x");
    run(&mut db, "ZADD b -0 a 0 e +inf high -1.5 x 1 f");
    run(&mut db, "SADD s g a");

    for wanted in [
        "3 a b s",
        "2 a b WEIGHTS -1 0",
        "2 a b AGGREGATE MIN",
        "1 a WEIGHTS -0",
    ] {
        for (read, store) in [("ZUNION", "ZUNIONSTORE"), ("ZINTER", "ZINTERSTORE")] {
            let replied = run(&mut db, &format!("{read} {wanted} WITHSCORES"));
            run(&mut db, &format!("{store} to {wanted}"));
            let stored = run(&mut db, "ZRANGE to 0 -1 WITHSCORES");
            assert_eq!(replied, stored, "{read} {wanted}");
        }
    }
}
