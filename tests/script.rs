use mq_kv::command::script::{self, Permit};
use mq_kv::command::{Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;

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

    fn eval_as(&mut self, permit: Permit, code: &str, keys: &[&str]) -> Reply {
        let mut args = vec!["MQ.EVAL".into(), code.into(), keys.len().to_string()];
        args.extend(keys.iter().map(|k| k.to_string()));
        let args: Vec<Vec<u8>> = args.into_iter().map(String::into_bytes).collect();
        let mut ctx = Context::new(&mut self.db, 1_000_000, &mut self.log);
        script::eval(&mut ctx, &args, permit).unwrap_or_else(|e| Reply::Error(format!("{e:?}")))
    }

    fn eval(&mut self, code: &str, keys: &[&str]) -> Reply {
        self.eval_as(Permit::ALL, code, keys)
    }

    fn logged(&self) -> Vec<String> {
        self.log
            .commands()
            .iter()
            .map(|c| String::from_utf8_lossy(&c.join(&b' ')).into_owned())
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

    let read_only = Permit {
        set: false,
        ..Permit::ALL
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
    // Printing goes nowhere, and does not stop the next script.
    s.eval(r#"print("x") | stderr("y")"#, &[]);
    assert_eq!(s.eval("1", &[]), Reply::Int(1));
}
