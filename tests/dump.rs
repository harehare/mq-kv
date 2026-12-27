//! `DUMP`, `RESTORE` and `COMMAND`.

mod common;

use common::Client;
use mq_kv::server::Config;

fn client() -> Client {
    Client::new(common::start(Config::default))
}

fn dump(client: &mut Client, key: &str) -> Vec<u8> {
    client.send(&format!("DUMP {key}"));
    client.read_bytes().expect("a payload")
}

fn restore(client: &mut Client, key: &str, ttl: &str, payload: &[u8], extra: &[&str]) -> String {
    let mut args = vec![
        b"RESTORE".to_vec(),
        key.into(),
        ttl.into(),
        payload.to_vec(),
    ];
    args.extend(extra.iter().map(|a| a.as_bytes().to_vec()));
    let mut out = Vec::new();
    mq_kv::resp::encode_command(&args, &mut out);
    client.write(&out);
    client.read()
}

#[test]
fn dumps_and_restores_each_type() {
    let mut c = client();

    for command in [
        "SET s hello EX 100",
        "HSET h a 1 b 2",
        "HEXPIRE h 100 FIELDS 1 a",
        "RPUSH l a b c",
        "SADD set 1 2 x",
        "ZADD z 1.5 a 2 b",
        "XADD st 1-1 f v",
        "XGROUP CREATE st g 0",
        "XREADGROUP GROUP g me STREAMS st >",
        "MD.SET md #",
        "MEM.ADD mem note",
    ] {
        let reply = c.run(command);
        assert!(!reply.starts_with('-'), "{command}: {reply}");
    }

    for key in ["s", "h", "l", "set", "z", "st", "md", "mem"] {
        let payload = dump(&mut c, key);
        let copy = format!("{key}2");
        assert_eq!(restore(&mut c, &copy, "0", &payload, &[]), "+OK", "{key}");
        assert_eq!(
            c.run(&format!("TYPE {copy}")),
            c.run(&format!("TYPE {key}"))
        );
        // The same value makes the same payload.
        assert_eq!(dump(&mut c, &copy), payload, "{key}");
    }

    let payload = dump(&mut c, "s");
    assert_eq!(c.run("TTL s2"), ":-1");
    assert!(restore(&mut c, "s2", "0", &payload, &[]).starts_with("-BUSYKEY"));
    assert_eq!(
        restore(&mut c, "s2", "50000", &payload, &["REPLACE"]),
        "+OK"
    );
    assert_eq!(c.run("TTL s2"), ":50");
    assert_eq!(
        restore(&mut c, "s2", "1", &payload, &["REPLACE", "ABSTTL"]),
        "+OK"
    );
    assert_eq!(c.run("EXISTS s2"), ":0");
    assert_eq!(c.run("HTTL h2 FIELDS 1 a"), "[:100]");

    let mut broken = payload.clone();
    broken[6] ^= 1;
    assert!(restore(&mut c, "x", "0", &broken, &[]).starts_with("-ERR DUMP payload"));
}

/// A payload with a good checksum may still ask for anything.
#[test]
fn a_made_up_payload_cannot_run_other_commands() {
    use aws_lc_rs::digest;

    let mut c = client();
    c.run("SET keep 1");

    for command in [
        "FLUSHALL",
        "DEL keep",
        "SET a b PX 1",
        "CONFIG SET maxmemory 1",
        "XGROUP DESTROY a g",
    ] {
        let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.into()).collect();
        let mut payload = b"MQKV\x01".to_vec();
        mq_kv::resp::encode_command(&args, &mut payload);
        let sum = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, &payload);
        payload.extend_from_slice(sum.as_ref());
        let reply = restore(&mut c, "a", "0", &payload, &[]);
        assert!(reply.starts_with("-ERR Bad data"), "{command}: {reply}");
    }

    // What a bad one had built so far does not get into the next.
    let sealed = |commands: &[&str]| {
        let mut payload = b"MQKV\x01".to_vec();

        for command in commands {
            let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.into()).collect();
            mq_kv::resp::encode_command(&args, &mut payload);
        }

        let sum = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, &payload);
        payload.extend_from_slice(sum.as_ref());
        payload
    };
    let half = sealed(&["RPUSH a old", "FLUSHALL"]);
    assert!(restore(&mut c, "l", "0", &half, &[]).starts_with("-ERR Bad data"));

    for (key, item) in [("l", "new"), ("m", "other"), ("n", "third")] {
        let whole = sealed(&[&format!("RPUSH a {item}")]);
        assert_eq!(restore(&mut c, key, "0", &whole, &[]), "+OK");
        assert_eq!(c.run(&format!("LRANGE {key} 0 -1")), format!("[{item}]"));
    }

    assert_eq!(c.run("GET keep"), "1");
}

#[test]
fn command_says_where_the_keys_are() {
    let mut c = client();
    assert_eq!(
        c.run("COMMAND INFO get nope"),
        "[[get :2 [+readonly +fast] :1 :1 :1 [+@read +@fast +@string] [] \
         [[flags [+RO +access] begin_search [type index spec [index :1]] \
         find_keys [type range spec [lastkey :0 keystep :1 limit :0]]]] []] *-1]"
    );
    assert_eq!(
        c.run("COMMAND INFO config|resetstat config|nope"),
        "[[config|resetstat :2 [+admin] :0 :0 :0 [+@admin +@dangerous +@slow] [] [] []] *-1]"
    );
    // The keys are with the subcommand, not the command that has them.
    let object = c.run("COMMAND INFO object");
    assert!(object.starts_with("[[object :-2 [+readonly] :0 :0 :0 "));
    assert!(object.contains("[object|freq :3 [+readonly] :2 :2 :1 "));
    assert!(object.contains("[object|help :2 [+readonly] :0 :0 :0 "));
    assert_eq!(c.run("COMMAND GETKEYS MSET a 1 b 2"), "[a b]");
    assert_eq!(c.run("COMMAND GETKEYS MQ.EVAL x 1 k v"), "[k]");
    assert_eq!(
        c.run("COMMAND LIST FILTERBY PATTERN zpop*"),
        "[zpopmin zpopmax]"
    );
    let count = c.run("COMMAND COUNT");
    assert!(count.trim_start_matches(':').parse::<u32>().unwrap() > 200);
}
