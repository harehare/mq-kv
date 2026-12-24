use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::eviction::{self, Policy};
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

    fn logged(&self) -> Vec<String> {
        self.log
            .commands()
            .iter()
            .map(|c| String::from_utf8_lossy(&c.join(&b' ')).into_owned())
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
    assert!(is_error(s.run("HELLO 3"), "NOPROTO"));
    assert!(matches!(s.run("HELLO 2"), Reply::Array(_)));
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
    assert!(s.db.expires.is_empty());
}

#[test]
fn eviction_prefers_idle_and_rare_keys() {
    for policy in [Policy::AllKeysLru, Policy::AllKeysLfu] {
        let mut s = Session::new();

        for i in 0..100 {
            s.run(&format!("SET old{i} v"));
        }

        s.now += 3_600_000;

        for i in 0..100 {
            s.run(&format!("SET new{i} v"));
        }

        let mut old = 0;

        for _ in 0..50 {
            let key = eviction::victim(&mut s.db, policy, s.now).unwrap();
            old += usize::from(key.starts_with(b"old"));
            s.db.remove(&key);
        }

        assert!(old >= 40, "{policy:?} evicted {old} old keys of 50");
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

        while let Some(key) = eviction::victim(&mut s.db, policy, s.now) {
            assert!(key.starts_with(b"temp"), "{policy:?}");
            s.db.remove(&key);
        }

        assert_eq!(s.db.dict.len(), 50);
    }
    let mut s = Session::new();
    s.run("SET k v");
    assert_eq!(eviction::victim(&mut s.db, Policy::NoEviction, s.now), None);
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
