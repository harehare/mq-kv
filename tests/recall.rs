use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;

const DAY: u64 = 86_400_000;

struct Session {
    db: Db,
    now: u64,
    log: Log,
}

impl Session {
    fn new() -> Self {
        Self {
            db: Db::new(),
            now: 1000 * DAY,
            log: Log::recording(),
        }
    }

    fn run(&mut self, args: &[&str]) -> Reply {
        let args: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
        let mut ctx = Context::new(&mut self.db, self.now, &mut self.log);
        command::execute(&mut ctx, &args)
    }

    fn search(&mut self, query: &str, options: &[&str]) -> String {
        let mut args = vec!["MEM.SEARCH", "m", query];
        args.extend(options);

        match self.run(&args) {
            Reply::Bulk(b) => String::from_utf8(b).unwrap(),
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn search_finds_words_in_english_and_japanese() {
    let mut s = Session::new();
    s.run(&["MEM.ADD", "m", "コミットに署名を付けない"]);
    s.run(&["MEM.ADD", "m", "テストセットを更新する"]);
    s.run(&["MEM.ADD", "m", "Run clippy before commit"]);
    assert_eq!(s.search("コミット", &[]), "- コミットに署名を付けない\n");
    assert_eq!(s.search("Clippy", &[]), "- Run clippy before commit\n");
    assert_eq!(s.search("署", &[]), "- コミットに署名を付けない\n");
    assert_eq!(s.search("database", &[]), "");
}

#[test]
fn ranking_uses_importance_and_recency() {
    let mut s = Session::new();
    s.run(&["MEM.ADD", "m", "old note"]);
    s.now += 90 * DAY;
    s.run(&["MEM.ADD", "m", "new note"]);
    s.run(&["MEM.ADD", "m", "vital note", "IMPORTANCE", "10"]);
    assert_eq!(
        s.search("note", &[]),
        "- vital note\n- new note\n- old note\n"
    );
    assert_eq!(s.search("", &["LIMIT", "1"]), "- vital note\n");
}

#[test]
fn budget_tags_and_multiline_notes() {
    let mut s = Session::new();
    s.run(&["MEM.ADD", "m", &"long ".repeat(100), "IMPORTANCE", "10"]);
    s.run(&["MEM.ADD", "m", "short\nsecond line", "TAG", "rule"]);
    assert_eq!(s.search("", &["BUDGET", "20"]), "- short\n  second line\n");
    assert_eq!(s.search("", &["TAG", "none"]), "");
    assert_eq!(
        s.run(&["MEM.SEARCH", "m", "", "TAG", "rule", "WITHIDS"]),
        Reply::Array(vec![Reply::Array(vec![
            Reply::Int(2),
            Reply::Bulk(b"short\nsecond line".to_vec())
        ])])
    );
}

#[test]
fn notes_expire_and_ids_are_not_reused() {
    let mut s = Session::new();
    s.run(&["MEM.ADD", "m", "stays"]);
    s.run(&["MEM.ADD", "m", "goes", "TTL", "7d"]);
    s.now += 7 * DAY;
    assert_eq!(s.run(&["MEM.LEN", "m"]), Reply::Int(1));
    assert_eq!(s.run(&["MEM.GET", "m", "2"]), Reply::Null);
    assert_eq!(s.search("", &[]), "- stays\n");
    assert_eq!(s.run(&["MEM.ADD", "m", "next"]), Reply::Int(3));
    assert_eq!(s.run(&["MEM.DEL", "m", "1", "3", "9"]), Reply::Int(2));
    assert_eq!(s.run(&["EXISTS", "m"]), Reply::Int(0));
}

#[test]
fn bad_input_changes_nothing() {
    let mut s = Session::new();

    for args in [
        &["MEM.ADD", "m", " "][..],
        &["MEM.ADD", "m", "x", "IMPORTANCE", "11"],
        &["MEM.ADD", "m", "x", "TTL", "soon"],
        &["MEM.ADD", "m", "x", "TAG"],
    ] {
        assert!(matches!(s.run(args), Reply::Error(_)), "{args:?}");
    }
    assert!(s.log.is_empty());
    assert_eq!(s.run(&["EXISTS", "m"]), Reply::Int(0));
    s.run(&["SET", "k", "v"]);
    assert!(matches!(s.run(&["MEM.ADD", "k", "x"]), Reply::Error(e) if e.starts_with("WRONGTYPE")));
}

#[test]
fn a_full_memory_forgets_the_weakest_note() {
    let mut s = Session::new();
    s.run(&["MEM.ADD", "m", "weakest", "IMPORTANCE", "1"]);

    for i in 1..mq_kv::recall::MAX_ENTRIES {
        s.run(&["MEM.ADD", "m", &format!("note {i}")]);
    }

    s.log.take();
    s.run(&["MEM.ADD", "m", "one more"]);
    assert_eq!(s.run(&["MEM.GET", "m", "1"]), Reply::Null);
    assert_eq!(
        s.run(&["MEM.LEN", "m"]),
        Reply::Int(mq_kv::recall::MAX_ENTRIES as i64)
    );
    assert_eq!(s.log.commands()[1].args[0], b"MEM.DEL");
}
