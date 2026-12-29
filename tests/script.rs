mod common;

use common::{Client, start};
use mq_kv::acl::Acl;
use mq_kv::command::script::{self, Gate, Runner};
use mq_kv::command::{Context, Log};
use mq_kv::db::{Db, DbIndex};
use mq_kv::resp::Reply;
use mq_kv::server::Config;

struct Session {
    db: Db,
    log: Log,
}

impl Session {
    fn new() -> Self {
        Self {
            db: Db::new(),
            log: Log::recording(),
        }
    }

    fn eval_as(&mut self, gate: Gate, code: &str, keys: &[&str]) -> Reply {
        let mut args = vec!["MQ.EVAL".into(), code.into(), keys.len().to_string()];
        args.extend(keys.iter().map(|k| k.to_string()));
        let args: Vec<Vec<u8>> = args.into_iter().map(String::into_bytes).collect();
        let mut ctx = Context::new(&mut self.db, 1_000_000, &mut self.log);
        script::eval(&mut ctx, &args, gate, &mut Vec::new(), &mut None)
            .unwrap_or_else(|e| Reply::Error(format!("{e:?}")))
    }

    fn eval(&mut self, code: &str, keys: &[&str]) -> Reply {
        self.eval_as(Gate::default(), code, keys)
    }

    fn logged(&self) -> Vec<String> {
        self.log
            .commands()
            .iter()
            .map(|c| String::from_utf8_lossy(&c.args.join(&b' ')).into_owned())
            .collect()
    }
}

fn is_error(reply: &Reply, part: &str) -> bool {
    matches!(reply, Reply::Error(m) if m.contains(part))
}

#[test]
fn logs_the_writes_and_not_the_script() {
    let mut s = Session::new();
    let limited = "if (to_number(kv_get(KEYS[0])) < 2): kv_incr(KEYS[0]) else: -1";
    assert_eq!(s.eval(limited, &["n"]), Reply::Int(1));
    assert_eq!(s.eval(limited, &["n"]), Reply::Int(2));
    assert_eq!(s.eval(limited, &["n"]), Reply::Int(-1));
    assert_eq!(s.logged(), ["INCR n", "INCR n"]);
}

#[test]
fn only_declared_keys_and_permitted_commands() {
    let mut s = Session::new();
    let reply = s.eval(r#"kv_get("other")"#, &["n"]);
    assert!(is_error(&reply, "did not declare"), "{reply:?}");

    let mut acl = Acl::default();
    let rules = ["on", "~*", "+@read"].map(String::from);
    acl.set_user("reader", &rules).unwrap();
    let read_only = Gate {
        user: Some(Runner {
            acl,
            name: "reader".into(),
            db: DbIndex::FIRST,
        }),
        ..Gate::default()
    };
    let reply = s.eval_as(read_only, r#"kv_set(KEYS[0], "v")"#, &["n"]);
    assert!(is_error(&reply, "NOPERM"), "{reply:?}");
    assert!(s.logged().is_empty());
}

#[test]
fn a_failure_keeps_the_data_and_earlier_writes() {
    let mut s = Session::new();
    let reply = s.eval(r#"kv_set(KEYS[0], "v") | error("boom")"#, &["k"]);
    assert!(is_error(&reply, "boom"), "{reply:?}");
    let reply = s.eval("var i = 0 | while (true): i += 1 end", &[]);
    assert!(is_error(&reply, "timed out"), "{reply:?}");
    assert_eq!(
        s.eval("kv_get(KEYS[0])", &["k"]),
        Reply::Bulk(b"v".to_vec())
    );
}

#[test]
fn any_command_on_the_declared_keys() {
    let mut s = Session::new();
    let release = r#"if (kv_get(KEYS[0]) == ARGV[0]): kv_call("DEL", [KEYS[0]]) else: 0"#;
    s.eval(r#"kv_call("SET", [KEYS[0], "me"])"#, &["lock"]);
    assert_eq!(
        s.eval(r#"kv_call("ZADD", [KEYS[0], 1, "a", 2.5, "b"])"#, &["z"]),
        Reply::Int(2)
    );
    assert_eq!(
        s.eval(
            r#"kv_call("ZRANGE", [KEYS[0], 0, -1, "WITHSCORES"])"#,
            &["z"]
        ),
        Reply::Array(
            ["a", "1", "b", "2.5"]
                .into_iter()
                .map(|v| Reply::Bulk(v.into()))
                .collect()
        )
    );
    assert_eq!(
        s.eval(&release.replace("ARGV[0]", r#""other""#), &["lock"]),
        Reply::Int(0)
    );
    assert_eq!(
        s.eval(&release.replace("ARGV[0]", r#""me""#), &["lock"]),
        Reply::Int(1)
    );

    for (code, why) in [
        (r#"kv_call("FLUSHALL", [])"#, "cannot be run from a script"),
        (r#"kv_call("KEYS", ["*"])"#, "cannot be run from a script"),
        (
            r#"kv_call("SORT", [KEYS[0]])"#,
            "cannot be run from a script",
        ),
        (
            r#"kv_call("CONFIG", ["GET", "*"])"#,
            "cannot be run from a script",
        ),
        (
            r#"kv_call("MQ.EVAL", ["1", 0])"#,
            "cannot be run from a script",
        ),
        (r#"kv_call("RENAME", [KEYS[0], "else"])"#, "did not declare"),
        (r#"kv_call("NOPE", [])"#, "unknown command"),
        (r#"kv_call("GET", [])"#, "wrong number"),
        (r#"kv_call("GET", KEYS[0])"#, "an array"),
    ] {
        let reply = s.eval(code, &["z"]);
        assert!(is_error(&reply, why), "{code}: {reply:?}");
    }
}

#[test]
fn a_program_reaches_nothing_outside_the_server() {
    let dir = std::env::temp_dir().join(format!("mq-kv-module-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("outside.mq"), r#"def found(): "read";"#).unwrap();
    let path = dir.join("outside").display().to_string();
    let mut s = Session::new();

    for code in [
        format!(r#"include "{path}" | found()"#),
        format!(r#"import "{path}" | outside::found()"#),
        "$HOME".to_string(),
        r#"env("HOME")"#.to_string(),
        "input()".to_string(),
    ] {
        let reply = s.eval(&code, &[]);
        assert!(
            matches!(reply, Reply::Error(_) | Reply::Null),
            "{code}: {reply:?}"
        );
    }

    std::fs::remove_dir_all(dir).unwrap();

    // What mq brings with it can still be used.
    assert_eq!(
        s.eval(
            r#"import "json" | json::json_parse("{\"id\": 7}")["id"]"#,
            &[]
        ),
        Reply::Int(7)
    );
    assert_eq!(
        s.eval(r#"{"a": 1}"#, &[]),
        Reply::Map(vec![Reply::Bulk(b"a".to_vec()), Reply::Int(1)])
    );
    // Printing goes nowhere, and does not stop the next script.
    s.eval(r#"print("x") | stderr("y")"#, &[]);
    assert_eq!(s.eval("1", &[]), Reply::Int(1));
}

/// Sends `MQ.EVAL code numkeys key...`.
fn evaluate(client: &mut Client, code: &str, keys: &[&str]) -> String {
    let count = keys.len().to_string();
    let mut args = vec!["MQ.EVAL", code, &count];
    args.extend(keys);
    client.send_args(&args);
    client.read()
}

#[test]
fn a_dict_replies_as_a_status_or_an_error() {
    let mut client = Client::new(start(Config::default));
    let mut eval = |code| evaluate(&mut client, code, &[]);

    assert_eq!(eval(r#"{"ok": "PONG"}"#), "+PONG");
    assert_eq!(eval(r#"{"err": "BUSY try later"}"#), "-BUSY try later");
    // A line break would end the reply early.
    assert_eq!(eval(r#"[{"ok": "a\r\nb"}]"#), "[+a  b]");
    // Any other dict is a map.
    assert_eq!(eval(r#"{"ok": 1}"#), "[ok :1]");
}

#[test]
fn a_script_tells_the_time() {
    let mut client = Client::new(start(Config::default));
    let time = evaluate(&mut client, r#"kv_call("TIME", [])"#, &[]);
    let (seconds, micros) = time.trim_matches(['[', ']']).split_once(' ').unwrap();

    assert!(seconds.parse::<u64>().unwrap() > 1_600_000_000, "{time}");
    assert!(micros.parse::<u32>().unwrap() < 1_000_000, "{time}");
}

#[test]
fn a_kept_script_runs_by_its_sha() {
    let mut client = Client::new(start(Config::default));
    let mut load = |code| {
        client.send_args(&["MQ.SCRIPT", "LOAD", code]);
        client.read()
    };
    let sha = load(r#"[kv_incr(KEYS[0]), ARGV[0]]"#);
    assert_eq!(sha.len(), 40, "{sha}");
    assert!(load("let =").starts_with("-ERR script:"));

    // Keys and arguments are those of each run.
    let upper = sha.to_uppercase();
    assert_eq!(client.run(&format!("MQ.EVALSHA {sha} 1 a x")), "[:1 x]");
    assert_eq!(client.run(&format!("MQ.EVALSHA {upper} 1 b y")), "[:1 y]");
    assert_eq!(client.run(&format!("MQ.EVALSHA {sha} 1 a z")), "[:2 z]");

    assert_eq!(client.run(&format!("MQ.SCRIPT EXISTS {sha} 0")), "[:1 :0]");
    assert_eq!(client.run("MQ.SCRIPT FLUSH"), "+OK");
    let gone = client.run(&format!("MQ.EVALSHA {sha} 1 a x"));
    assert!(gone.starts_with("-NOSCRIPT"), "{gone}");
    assert!(client.run("MQ.SCRIPT KILL").starts_with("-ERR"));
}

#[test]
fn a_script_publishes() {
    let primary = start(Config::default);
    let replica = start(Config::default);
    let mut client = Client::new(primary);
    let mut other = Client::new(replica);
    other.run(&format!("REPLICAOF {} {}", primary.ip(), primary.port()));
    other.until("INFO replication", |info| {
        info.contains("master_link_status:up")
    });

    let mut here = Client::new(primary);
    let mut there = Client::new(replica);
    here.run("SUBSCRIBE news");
    there.run("SUBSCRIBE news");

    let publish = r#"kv_call("PUBLISH", ["news", "from a script"])"#;
    assert_eq!(evaluate(&mut client, publish, &[]), ":1");
    assert_eq!(here.read(), "[message news from a script]");
    assert_eq!(there.read(), "[message news from a script]");

    // The subscriptions are there still after a script that failed.
    let failing = r#"kv_call("PUBLISH", ["news", "first"]) | error("MINE")"#;
    assert!(evaluate(&mut client, failing, &[]).contains("MINE"));
    assert_eq!(here.read(), "[message news first]");
    assert!(evaluate(&mut client, publish, &["a", "b"]).starts_with(':'));
    assert_eq!(here.read(), "[message news from a script]");

    // A user may publish from a script only where they may anyway.
    client.run("ACL SETUSER narrow on nopass ~* resetchannels &own +@all");
    client.run("AUTH narrow any");
    let refused = evaluate(&mut client, publish, &[]);
    assert!(refused.to_lowercase().contains("channel"), "{refused}");
}
