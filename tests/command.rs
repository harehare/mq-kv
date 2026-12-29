use mq_kv::command::{self, Context, Log};
use mq_kv::db::{Databases, Db, DbIndex};
use mq_kv::eviction::{Policy, Pool};
use mq_kv::resp::Reply;

struct Session {
    db: Db,
    now: u64,
    log: Log,
}

impl Session {
    fn new() -> Self {
        Self {
            db: Db::new(),
            now: 1_000_000,
            log: Log::recording(),
        }
    }

    fn run(&mut self, line: &str) -> Reply {
        let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
        let mut ctx = Context::new(&mut self.db, self.now, &mut self.log);
        command::execute(&mut ctx, &args)
    }

    /// What `pool` would evict next.
    fn victim(&mut self, pool: &mut Pool, policy: Policy) -> Option<Vec<u8>> {
        let mut dbs = Databases::default();
        std::mem::swap(&mut dbs[DbIndex::FIRST], &mut self.db);
        let victim = pool.victim(&mut dbs, policy, mq_kv::eviction::SAMPLES, self.now);
        std::mem::swap(&mut dbs[DbIndex::FIRST], &mut self.db);
        victim.map(|(_, key)| key)
    }

    fn logged(&self) -> Vec<String> {
        self.log
            .commands()
            .iter()
            .map(|c| String::from_utf8_lossy(&c.args.join(&b' ')).into_owned())
            .collect()
    }
}

fn bulk(s: &str) -> Reply {
    Reply::Bulk(s.as_bytes().to_vec())
}

fn array(items: &[&str]) -> Reply {
    Reply::Array(items.iter().map(|s| bulk(s)).collect())
}

fn is_error(reply: Reply, code: &str) -> bool {
    matches!(reply, Reply::Error(m) if m.starts_with(code))
}

#[test]
fn set_options_and_expiry() {
    let mut s = Session::new();
    assert_eq!(s.run("SET k a EX 10"), Reply::ok());
    assert_eq!(s.run("SET k b NX"), Reply::Null);
    assert_eq!(s.run("SET k b XX KEEPTTL GET"), bulk("a"));
    assert_eq!(s.run("TTL k"), Reply::Int(10));
    s.now += 10_000;
    assert_eq!(s.run("GET k"), Reply::Null);
    assert_eq!(s.run("TTL k"), Reply::Int(-2));
    assert!(is_error(s.run("SET k v EX 0"), "ERR"));
    assert_eq!(
        s.logged(),
        ["SET k a PXAT 1010000", "SET k b PXAT 1010000", "DEL k"]
    );
}

#[test]
fn relative_times_are_logged_as_absolute() {
    let mut s = Session::new();
    s.run("SET k v");
    assert_eq!(s.run("EXPIRE k 5"), Reply::Int(1));
    assert_eq!(s.run("PERSIST k"), Reply::Int(1));
    assert_eq!(s.run("TTL k"), Reply::Int(-1));
    assert_eq!(s.run("EXPIRE k -1"), Reply::Int(1));
    assert_eq!(
        s.logged(),
        ["SET k v", "PEXPIREAT k 1005000", "PERSIST k", "DEL k"]
    );
}

#[test]
fn counters() {
    let mut s = Session::new();
    assert_eq!(s.run("INCR n"), Reply::Int(1));
    assert_eq!(s.run("DECRBY n 3"), Reply::Int(-2));
    s.run("SET n 9223372036854775807");
    assert!(is_error(s.run("INCR n"), "ERR increment"));
    s.run("SET n x");
    assert!(is_error(s.run("INCR n"), "ERR value"));
}

#[test]
fn collections() {
    let mut s = Session::new();
    s.run("RPUSH l a b c");
    s.run("LPUSH l z");
    assert_eq!(s.run("LRANGE l 0 -1"), array(&["z", "a", "b", "c"]));
    assert_eq!(s.run("LRANGE l 5 9"), array(&[]));
    assert_eq!(s.run("LINDEX l -1"), bulk("c"));
    assert_eq!(s.run("LPOP l"), bulk("z"));
    assert_eq!(s.run("RPOP l 9"), array(&["c", "b", "a"]));
    assert_eq!(s.run("EXISTS l"), Reply::Int(0));

    assert_eq!(s.run("HSET h a 1 b 2"), Reply::Int(2));
    assert_eq!(s.run("HINCRBY h a 5"), Reply::Int(6));
    assert_eq!(s.run("HGET h a"), bulk("6"));
    assert_eq!(s.run("HDEL h a b"), Reply::Int(2));
    assert_eq!(s.run("TYPE h"), Reply::Simple("none"));

    assert_eq!(s.run("SADD s x x y"), Reply::Int(2));
    assert_eq!(s.run("SISMEMBER s x"), Reply::Int(1));
    assert_eq!(s.run("SREM s x y"), Reply::Int(2));

    s.run("ZADD z 2 b 1 a 3 c");
    s.run("ZINCRBY z 5 a");
    assert_eq!(
        s.run("ZRANGE z 0 1 WITHSCORES"),
        array(&["b", "2", "c", "3"])
    );
    assert_eq!(s.run("ZRANK z a"), Reply::Int(2));
    assert!(is_error(s.run("ZADD z 1 d x e"), "ERR"));
    assert_eq!(s.run("ZCARD z"), Reply::Int(3));
}

#[test]
fn wrong_type_changes_nothing() {
    let mut s = Session::new();
    s.run("SET k v");

    for command in ["LPUSH k a", "HSET k f v", "SADD k a", "ZADD k 1 a"] {
        assert!(is_error(s.run(command), "WRONGTYPE"), "{command}");
    }

    assert_eq!(s.run("GET k"), bulk("v"));
    assert_eq!(s.logged(), ["SET k v"]);
}

#[test]
fn connection_setup() {
    let mut s = Session::new();
    assert!(is_error(s.run("HELLO 4"), "NOPROTO"));
    assert!(matches!(s.run("HELLO 3"), Reply::Map(_)));
    assert_eq!(s.run("SELECT 0"), Reply::ok());
    assert!(is_error(s.run("SELECT 1"), "ERR"));
    assert_eq!(s.run("LPOP none"), Reply::Null);
    assert_eq!(s.run("LPOP none 2"), Reply::NullArray);
    assert!(s.log.is_empty());
}

#[test]
fn active_expiry_removes_untouched_keys() {
    let mut s = Session::new();

    for i in 0..1000 {
        s.run(&format!("SET k{i} v PX 100"));
    }

    s.run("SET keep v");
    let later = s.now + 100;

    for _ in 0..1000 {
        s.db.expire_cycle(later, std::time::Duration::from_millis(1));
    }

    assert_eq!(s.db.dict.len(), 1);
    assert!(s.db.expiring() == 0);
}

#[test]
fn eviction_prefers_idle_and_rare_keys() {
    for policy in [
        Policy::AllKeysLru,
        Policy::AllKeysLfu,
        Policy::VolatileLru,
        Policy::VolatileLfu,
        Policy::VolatileTtl,
    ] {
        let mut s = Session::new();

        for i in 0..100 {
            s.run(&format!("SET old{i} v EX 9000"));
        }

        s.now += 3_600_000;

        for i in 0..100 {
            s.run(&format!("SET new{i} v EX 9000"));
        }

        let mut old = 0;
        let mut pool = Pool::default();

        for _ in 0..50 {
            let key = s.victim(&mut pool, policy).unwrap();
            old += usize::from(key.starts_with(b"old"));
            s.db.remove(&key);
        }

        assert!(old >= 48, "{policy:?} evicted {old} old keys of 50");
    }
}

#[test]
fn volatile_policies_only_take_keys_with_an_expiry() {
    for policy in [
        Policy::VolatileLru,
        Policy::VolatileLfu,
        Policy::VolatileRandom,
        Policy::VolatileTtl,
    ] {
        let mut s = Session::new();

        for i in 0..50 {
            s.run(&format!("SET keep{i} v"));
            s.run(&format!("SET temp{i} v EX 100"));
        }

        let mut pool = Pool::default();

        while let Some(key) = s.victim(&mut pool, policy) {
            assert!(key.starts_with(b"temp"), "{policy:?}");
            s.db.remove(&key);
        }

        assert_eq!(s.db.dict.len(), 50);
    }
    let mut s = Session::new();
    s.run("SET k v");
    let mut pool = Pool::default();
    assert_eq!(s.victim(&mut pool, Policy::NoEviction), None);
}

#[test]
fn what_was_used_since_it_was_seen_stays() {
    let mut s = Session::new();
    let mut pool = Pool::default();

    for i in 0..40 {
        s.run(&format!("SET k{i} v"));
    }

    s.now += 60_000;
    let first = s.victim(&mut pool, Policy::AllKeysLru).unwrap();
    s.db.remove(&first);

    // All but one are used again, also those already in the pool.
    let last = (0..40)
        .map(|i| format!("k{i}"))
        .find(|k| k.as_bytes() != first);
    let last = last.unwrap();

    for i in 0..40 {
        if format!("k{i}") != last {
            s.run(&format!("GET k{i}"));
        }
    }

    let mut order = Vec::new();

    while let Some(key) = s.victim(&mut pool, Policy::AllKeysLru) {
        s.db.remove(&key);
        order.push(key);
    }

    assert_eq!(order.len(), 39);
    // Five draws at a time find it well before the end.
    let place = order.iter().position(|k| k == last.as_bytes()).unwrap();
    assert!(place < 30, "{place}");
}

#[test]
fn writing_a_key_again_keeps_how_often_it_is_used() {
    let mut s = Session::new();
    s.run("SET k v");

    for _ in 0..2000 {
        s.run("GET k");
    }

    let Reply::Int(before) = s.run("OBJECT FREQ k") else {
        panic!("no frequency");
    };
    assert!(before > 15, "{before}");

    for write in ["SET k w", "SET k w EX 100", "MSET k x", "SETEX k 100 y"] {
        s.run(write);
        let Reply::Int(after) = s.run("OBJECT FREQ k") else {
            panic!("no frequency");
        };
        assert!(after >= before, "{write}: {before} {after}");
    }

    // Another key by the same name starts anew.
    s.run("DEL k");
    s.run("SET k v");
    assert_eq!(s.run("OBJECT FREQ k"), Reply::Int(5));
}

#[test]
fn spop_is_logged_as_what_it_removed() {
    let mut s = Session::new();
    s.run("SADD s a b c d");
    s.run("SPOP s 3");
    let logged = s.logged();
    let last = logged.last().unwrap();
    assert!(last.starts_with("SREM s "), "{last}");
    assert_eq!(last.split(' ').count(), 5);
    assert_eq!(s.run("SCARD s"), Reply::Int(1));
}

#[test]
fn compare_and_set_or_delete() {
    let mut s = Session::new();
    assert_eq!(s.run("SET k b IFEQ a"), Reply::Null);
    assert_eq!(s.run("SET k a"), Reply::ok());
    assert_eq!(s.run("SET k b IFEQ x GET"), bulk("a"));
    assert_eq!(s.run("SET k b IFEQ a"), Reply::ok());
    assert!(is_error(s.run("SET k c NX IFEQ b"), "ERR"));
    assert_eq!(s.run("DELIFEQ k a"), Reply::Int(0));
    assert_eq!(s.run("DELIFEQ k b"), Reply::Int(1));
    assert_eq!(s.run("DELIFEQ k b"), Reply::Int(0));
    s.run("RPUSH l a");
    assert!(is_error(s.run("DELIFEQ l a"), "WRONGTYPE"));
    assert!(is_error(s.run("SET l v IFEQ a"), "WRONGTYPE"));
}

#[test]
fn getex_changes_the_expiry() {
    let mut s = Session::new();
    s.run("SET k v");
    assert_eq!(s.run("GETEX k EX 10"), bulk("v"));
    assert_eq!(s.run("TTL k"), Reply::Int(10));
    assert_eq!(s.run("GETEX k PERSIST"), bulk("v"));
    assert_eq!(s.run("TTL k"), Reply::Int(-1));
    assert_eq!(s.run("GETEX k PXAT 1"), bulk("v"));
    assert_eq!(s.run("GET k"), Reply::Null);
    assert_eq!(s.run("GETEX k EX 10"), Reply::Null);
    assert_eq!(
        s.logged(),
        ["SET k v", "PEXPIREAT k 1010000", "PERSIST k", "DEL k"]
    );
}

#[test]
fn float_increments_log_the_result() {
    let mut s = Session::new();
    s.run("SET k 10 PX 5000");
    assert_eq!(s.run("INCRBYFLOAT k 0.5"), bulk("10.5"));
    assert_eq!(s.run("HINCRBYFLOAT h f -1.5"), bulk("-1.5"));
    assert!(is_error(s.run("INCRBYFLOAT k inf"), "ERR"));
    assert!(is_error(s.run("HINCRBYFLOAT h f x"), "ERR"));
    assert_eq!(
        s.logged(),
        [
            "SET k 10 PXAT 1005000",
            "SET k 10.5 PXAT 1005000",
            "HSET h f -1.5"
        ]
    );
}

#[test]
fn zadd_options() {
    let mut s = Session::new();
    assert_eq!(s.run("ZADD z XX 1 a"), Reply::Int(0));
    assert_eq!(s.run("EXISTS z"), Reply::Int(0));
    assert_eq!(s.run("ZADD z 5 a"), Reply::Int(1));
    assert_eq!(s.run("ZADD z NX 9 a 2 b"), Reply::Int(1));
    assert_eq!(s.run("ZADD z GT CH 3 a 4 b"), Reply::Int(1));
    assert_eq!(s.run("ZADD z LT CH 1 a 9 b"), Reply::Int(1));
    assert_eq!(s.run("ZADD z INCR 2 a"), bulk("3"));
    assert_eq!(s.run("ZADD z NX INCR 2 a"), Reply::Null);
    assert_eq!(
        s.run("ZRANGE z 0 -1 WITHSCORES"),
        array(&["a", "3", "b", "4"])
    );
    assert!(is_error(s.run("ZADD z NX XX 1 a"), "ERR"));
    assert!(is_error(s.run("ZADD z GT LT 1 a"), "ERR"));
    assert!(is_error(s.run("ZADD z INCR 1 a 2 b"), "ERR"));
    assert!(is_error(s.run("ZADD z CH 1"), "ERR"));
}

#[test]
fn copy_is_independent_of_its_source() {
    let mut s = Session::new();
    s.run("RPUSH a x");
    s.run("PEXPIRE a 5000");
    assert_eq!(s.run("COPY a b"), Reply::Int(1));
    assert_eq!(s.run("PTTL b"), Reply::Int(5000));
    s.run("RPUSH a y");
    assert_eq!(s.run("LRANGE b 0 -1"), array(&["x"]));
    assert_eq!(s.run("COPY a b"), Reply::Int(0));
    assert_eq!(s.run("COPY a b REPLACE"), Reply::Int(1));
    assert_eq!(s.run("LLEN b"), Reply::Int(2));
    assert_eq!(s.run("COPY none c"), Reply::Int(0));
    assert!(is_error(s.run("COPY a a"), "ERR"));
}

#[test]
fn hash_fields_expire_on_their_own() {
    let mut s = Session::new();
    s.run("HSET h a 1 b 2 c 3");
    assert_eq!(
        s.run("HEXPIRE h 10 FIELDS 2 a none"),
        Reply::Array(vec![Reply::Int(1), Reply::Int(-2)])
    );
    assert_eq!(
        s.run("HTTL h FIELDS 2 a b"),
        Reply::Array(vec![Reply::Int(10), Reply::Int(-1)])
    );
    // `HINCRBY` keeps the expiry and `HSET` drops it.
    s.run("HINCRBY h a 1");
    s.run("HEXPIRE h 10 FIELDS 1 b");
    s.run("HSET h b 5");
    s.now += 10_000;
    assert_eq!(s.run("HGET h a"), Reply::Null);
    assert_eq!(s.run("HGET h b"), bulk("5"));
    assert_eq!(s.run("HLEN h"), Reply::Int(2));
    assert_eq!(s.logged().last().map(String::as_str), Some("HDEL h a"));
}

#[test]
fn a_hash_goes_when_its_last_field_does() {
    let mut s = Session::new();
    s.run("HSET h a 1");
    s.run("HPEXPIRE h 5 FIELDS 1 a");
    s.now += 5;
    assert_eq!(s.run("TYPE h"), Reply::Simple("none"));
    assert_eq!(
        s.logged(),
        ["HSET h a 1", "HPEXPIREAT h 1000005 FIELDS 1 a", "HDEL h a"]
    );
}

#[test]
fn a_float_increment_replays_with_the_field_expiry() {
    let mut s = Session::new();
    s.run("HSET h a 1");
    s.run("HPEXPIRE h 5000 FIELDS 1 a");
    s.run("HINCRBYFLOAT h a 0.5");
    assert_eq!(
        s.logged()[2..],
        ["HSET h a 1.5", "HPEXPIREAT h 1005000 FIELDS 1 a"]
    );
}

#[test]
fn the_cycle_removes_untouched_fields() {
    let mut s = Session::new();
    s.run("HSET h a 1 b 2");
    s.run("HPEXPIRE h 5 FIELDS 1 a");
    s.run("RENAME h moved");
    let removed =
        s.db.field_expire_cycle(s.now + 5, std::time::Duration::from_secs(1));
    assert_eq!(removed.removed, [(b"moved".to_vec(), vec![b"a".to_vec()])]);
    assert!(!removed.more);
    assert_eq!(s.run("HLEN moved"), Reply::Int(1));
}

/// Every item of a whole scan of one key, and how many calls it took.
fn scan_all(s: &mut Session, command: &str, key: &str) -> (Vec<Vec<u8>>, usize) {
    let (mut cursor, mut items, mut calls) = ("0".to_string(), Vec::new(), 0);

    loop {
        let Reply::Array(reply) = s.run(&format!("{command} {key} {cursor} COUNT 50")) else {
            panic!("no scan reply");
        };
        let [Reply::Bulk(next), Reply::Array(found)] = &reply[..] else {
            panic!("odd scan reply");
        };
        items.extend(found.iter().map(|item| match item {
            Reply::Bulk(b) => b.clone(),
            other => panic!("{other:?}"),
        }));
        cursor = String::from_utf8(next.clone()).unwrap();
        calls += 1;

        if cursor == "0" {
            return (items, calls);
        }
    }
}

#[test]
fn large_collections_scan_in_parts() {
    let mut s = Session::new();

    for i in 0..1000 {
        s.run(&format!("SADD s {i}"));
        s.run(&format!("HSET h {i} v{i}"));
        s.run(&format!("ZADD z {i} {i}"));
    }

    for (command, key, per_entry) in [("SSCAN", "s", 1), ("HSCAN", "h", 2), ("ZSCAN", "z", 2)] {
        let (items, calls) = scan_all(&mut s, command, key);
        assert!(calls > 5, "{command} took {calls} calls");
        let mut names: Vec<_> = items.iter().step_by(per_entry).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 1000, "{command}");
    }

    s.run("SADD small a b");
    assert_eq!(scan_all(&mut s, "SSCAN", "small").1, 1);
}

#[test]
fn a_member_present_throughout_is_scanned_despite_changes() {
    let mut s = Session::new();

    for i in 0..300 {
        s.run(&format!("SADD s keep{i}"));
    }

    let (mut cursor, mut seen) = ("0".to_string(), std::collections::HashSet::new());
    let mut round = 0;

    loop {
        let Reply::Array(reply) = s.run(&format!("SSCAN s {cursor}")) else {
            panic!("no scan reply");
        };
        let [Reply::Bulk(next), Reply::Array(found)] = &reply[..] else {
            panic!("odd scan reply");
        };

        for item in found {
            if let Reply::Bulk(b) = item {
                seen.insert(b.clone());
            }
        }

        // Growth and shrinking, so that the table is rehashed mid-scan.
        for i in 0..2000 {
            let verb = if round % 4 < 2 { "SADD" } else { "SREM" };
            s.run(&format!("{verb} s other{i}"));
        }

        cursor = String::from_utf8(next.clone()).unwrap();
        round += 1;

        if cursor == "0" || round > 10_000 {
            break;
        }
    }

    assert_eq!(cursor, "0");
    assert!((0..300).all(|i| seen.contains(format!("keep{i}").as_bytes())));
}

#[test]
fn set_and_get_hash_fields_with_an_expiry() {
    let mut s = Session::new();
    assert_eq!(s.run("HSETEX h EX 10 FIELDS 1 a 1"), Reply::Int(1));
    assert_eq!(s.run("HSETEX h FNX FIELDS 1 a 2"), Reply::Int(0));
    assert_eq!(s.run("HSETEX h KEEPTTL FIELDS 1 a 3"), Reply::Int(1));
    assert_eq!(
        s.run("HGETEX h PERSIST FIELDS 2 a b"),
        Reply::Array(vec![bulk("3"), Reply::Null])
    );
    // Replaying the log gives the same expiries.
    assert_eq!(
        s.logged(),
        [
            "HSET h a 1",
            "HPEXPIREAT h 1010000 FIELDS 1 a",
            "HSET h a 3",
            "HPEXPIREAT h 1010000 FIELDS 1 a",
            "HPERSIST h FIELDS 1 a"
        ]
    );
}

#[test]
fn only_what_was_removed_is_logged() {
    let mut s = Session::new();
    s.run("SET a 1");
    assert_eq!(s.run("DEL a none"), Reply::Int(1));
    assert_eq!(s.run("DEL none"), Reply::Int(0));
    assert_eq!(s.run("SINTERSTORE d none"), Reply::Int(0));
    assert_eq!(s.logged(), ["SET a 1", "DEL a"]);
}

#[test]
fn scan_can_keep_to_one_type() {
    let mut s = Session::new();
    s.run("SET a 1");
    s.run("RPUSH b x");

    let page = |found: &[&str]| Reply::Array(vec![bulk("0"), array(found)]);
    assert_eq!(s.run("SCAN 0 TYPE string"), page(&["a"]));
    assert_eq!(s.run("SCAN 0 TYPE LIST COUNT 100"), page(&["b"]));
    assert_eq!(s.run("SCAN 0 TYPE zset"), page(&[]));
    assert!(is_error(s.run("SCAN 0 TYPE nope"), "ERR"));
}

#[test]
fn a_number_is_read_only_as_it_is_written_back() {
    let mut s = Session::new();
    s.run("SET k x");

    for odd in ["007", "+7", "-0"] {
        for line in [
            format!("EXPIRE k {odd}"),
            format!("GETRANGE k {odd} 1"),
            format!("INCRBY n {odd}"),
        ] {
            assert!(
                is_error(s.run(&line), "ERR value is not an integer"),
                "{line}"
            );
        }
    }

    // Seconds too many to be ms are a slip, not a time long past. Ms are taken
    // as given, as Valkey does.
    for command in ["EXPIRE", "EXPIREAT"] {
        let reply = s.run(&format!("{command} k -9223372036854775808"));
        assert!(is_error(reply, "ERR invalid expire time"), "{command}");
    }

    assert_eq!(s.run("GET k"), bulk("x"));
}

#[test]
fn an_option_said_twice_is_taken_as_valkey_takes_it() {
    let mut s = Session::new();
    s.run("SET k v EX 10 EX 20");
    assert_eq!(s.run("TTL k"), Reply::Int(20));
    assert!(is_error(s.run("SET k v EX 10 PX 10"), "ERR syntax"));
    assert!(is_error(s.run("SET k v IFEQ v IFEQ v"), "ERR syntax"));
    assert!(is_error(s.run("GETEX k EX 10 PERSIST"), "ERR syntax"));
    s.run("ZADD z 1 a");
    assert!(is_error(s.run("ZRANGE z 0 -1 REV REV"), "ERR syntax"));
    assert!(is_error(s.run("FLUSHDB now"), "ERR syntax"));
    assert_eq!(s.run("EXISTS z"), Reply::Int(1));
    s.run("HSET h f 1");
    assert_eq!(
        s.run("HSCAN h 0 NOVALUES"),
        Reply::Array(vec![bulk("0"), array(&["f"])])
    );
}

#[test]
fn a_missing_key_is_told_from_an_empty_result() {
    let mut s = Session::new();
    s.run("SADD s a");
    s.run("ZADD z 1 a");

    for (command, reply) in [
        ("SISMEMBER s a XX", Reply::Int(1)),
        ("SISMEMBER s b XX", Reply::Int(0)),
        ("SISMEMBER none b XX", Reply::Int(-1)),
        ("SISMEMBER none b", Reply::Int(0)),
        ("ZRANGE z 5 9 XX", Reply::Array(vec![])),
        ("ZRANGE none 5 9 XX", Reply::NullArray),
        ("ZRANGE none 5 9", Reply::Array(vec![])),
        ("ZREVRANGE none 0 1 XX WITHSCORES", Reply::NullArray),
        ("ZRANGEBYSCORE none 0 1 LIMIT 0 1 XX", Reply::NullArray),
        ("ZREVRANGEBYLEX z + - XX", Reply::Array(vec![bulk("a")])),
        ("SET k 1 IFNE 5", Reply::ok()),
        ("SET k 2 IFNE 1", Reply::Null),
        ("SET k 2 IFNE 5 GET", bulk("1")),
        ("SET k 3 IFNE 2 GET", bulk("2")),
        ("GET k", bulk("2")),
        ("HSETEX h XX FIELDS 1 f v", Reply::Int(0)),
        ("HSETEX h NX FIELDS 1 f v", Reply::Int(1)),
        ("HSETEX h NX FIELDS 1 g v", Reply::Int(0)),
    ] {
        assert_eq!(s.run(command), reply, "{command}");
    }

    assert!(is_error(s.run("ZRANGESTORE d z 0 1 XX"), "ERR"));
    assert!(is_error(s.run("ZREVRANGE z 0 1 REV"), "ERR"));
}

#[test]
fn a_reversed_range_means_nothing_to_bitcount_alone() {
    let mut s = Session::new();
    s.run("SET k abc");
    assert_eq!(s.run("BITCOUNT k -100 -200"), Reply::Int(0));
    assert_eq!(s.run("BITPOS k 0 -100 -200"), Reply::Int(0));
    assert_eq!(s.run("BITPOS k 1 -100 -200"), Reply::Int(1));
    assert_eq!(s.run("BITPOS k 1 -2 -3"), Reply::Int(-1));
}

#[test]
fn what_is_wrong_with_expire_is_told_as_valkey_tells_it() {
    let mut s = Session::new();
    for (command, error) in [
        ("EXPIRE k abc BAD", "ERR Unsupported option BAD"),
        (
            "EXPIRE k abc NX XX",
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ),
        (
            "EXPIRE k 1 GT LT",
            "ERR GT and LT options at the same time are not compatible",
        ),
        (
            "PING a b",
            "ERR wrong number of arguments for 'ping' command",
        ),
    ] {
        assert_eq!(s.run(command), Reply::Error(error.into()), "{command}");
    }
}

#[test]
fn xread_plus_reads_the_last_entry() {
    let mut s = Session::new();
    assert_eq!(s.run("XREAD STREAMS s +"), Reply::NullArray);
    s.run("XADD s 1-1 a 1");
    s.run("XADD s 2-5 b 2");
    let last = s.run("XRANGE s 2-5 2-5");
    let read = Reply::Array(vec![Reply::Array(vec![bulk("s"), last])]);
    assert_eq!(s.run("XREAD COUNT 5 STREAMS s +"), read);
}
