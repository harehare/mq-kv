use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::{Args, Reply};

const DOC: &str = "# Design\n\nIntro.\n\n## Storage\n\nWAL.\n\n### Pages\n\n8 KiB.\n\n## API\n\n```rust\nfn main() {}\n```\n";

fn run(db: &mut Db, args: &[&str]) -> Reply {
    let args: Args = args.iter().map(|a| a.as_bytes().to_vec()).collect();
    let mut log = Log::recording();
    let mut ctx = Context::new(db, 1000, &mut log);
    command::execute(&mut ctx, &args)
}

fn bulk(s: &str) -> Reply {
    Reply::Bulk(s.as_bytes().to_vec())
}

fn array(items: &[&str]) -> Reply {
    Reply::Array(items.iter().map(|s| bulk(s)).collect())
}

fn doc() -> Db {
    let mut db = Db::new();
    assert_eq!(run(&mut db, &["MD.SET", "d", DOC]), Reply::ok());
    db
}

#[test]
fn headings_and_sections() {
    let mut db = doc();
    assert_eq!(
        run(&mut db, &["MD.TOC", "d"]),
        array(&["# Design", "## Storage", "### Pages", "## API"])
    );
    assert_eq!(
        run(&mut db, &["MD.SECTION", "d", "Storage"]),
        bulk("## Storage\n\nWAL.\n\n### Pages\n\n8 KiB.")
    );
    assert_eq!(
        run(&mut db, &["MD.SECTION", "d", "### Pages"]),
        bulk("### Pages\n\n8 KiB.")
    );
    assert_eq!(run(&mut db, &["MD.SECTION", "d", "## Pages"]), Reply::Null);
    assert_eq!(run(&mut db, &["MD.GET", "d"]), bulk(DOC));
    assert_eq!(run(&mut db, &["TYPE", "d"]), Reply::Simple("markdown"));
    assert!(matches!(run(&mut db, &["GET", "d"]), Reply::Error(e) if e.starts_with("WRONGTYPE")));
}

#[test]
fn append_goes_to_the_end_of_the_section() {
    let mut db = doc();
    run(&mut db, &["MD.APPEND", "d", "Storage", "Added."]);
    assert_eq!(
        run(&mut db, &["MD.SECTION", "d", "Storage"]),
        bulk("## Storage\n\nWAL.\n\n### Pages\n\n8 KiB.\nAdded.")
    );
    run(&mut db, &["MD.APPEND", "d", "Log", "- one"]);
    run(&mut db, &["MD.APPEND", "d", "Log", "- two"]);
    assert_eq!(
        run(&mut db, &["MD.SECTION", "d", "Log"]),
        bulk("## Log\n\n- one\n- two")
    );
    run(&mut db, &["MD.APPEND", "new", "Log", "- x"]);
    assert_eq!(run(&mut db, &["MD.GET", "new"]), bulk("## Log\n\n- x\n"));
}

#[test]
fn queries() {
    let mut db = doc();
    assert_eq!(
        run(&mut db, &["MD.QUERY", "d", ".h2"]),
        array(&["## Storage", "## API"])
    );
    assert_eq!(
        run(&mut db, &["MD.QUERY", "d", ".code"]),
        array(&["```rust\nfn main() {}\n```"])
    );
    assert!(matches!(
        run(&mut db, &["MD.QUERY", "d", "("]),
        Reply::Error(_)
    ));
}

#[test]
fn queries_cannot_reach_outside_the_document() {
    let mut db = doc();
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let read = format!("read_file({manifest:?})");

    for program in [
        "$HOME",
        r#"getenv("HOME")"#,
        &read,
        r#"import "Cargo""#,
        r#"http("GET", "http://127.0.0.1:1/")"#,
    ] {
        let reply = run(&mut db, &["MD.QUERY", "d", program]);
        let shown = format!("{reply:?}");
        assert!(matches!(reply, Reply::Error(_)), "{program}: {shown}");
    }
}

#[test]
fn runaway_queries_and_documents_are_stopped() {
    let mut db = doc();

    for program in [
        "while(true): 1;",
        "def f(x): f(x); | f(1)",
        "until(false): 1;",
    ] {
        let started = std::time::Instant::now();
        let reply = run(&mut db, &["MD.QUERY", "d", program]);
        assert!(started.elapsed().as_secs() < 5, "{program}");
        assert!(matches!(reply, Reply::Error(_)), "{program}: {reply:?}");
    }
    let nested = format!("{} x", ">".repeat(100_000));
    assert!(matches!(
        run(&mut db, &["MD.SET", "n", &nested]),
        Reply::Error(_)
    ));
}
