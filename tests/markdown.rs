use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::markdown::Document;
use mq_kv::resp::{Args, Reply};
use proptest::prelude::*;
use rstest::rstest;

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

#[rstest]
#[case::environment("$HOME")]
#[case::variable(r#"getenv("HOME")"#)]
#[case::file(concat!("read_file(\"", env!("CARGO_MANIFEST_DIR"), "/Cargo.toml\")"))]
#[case::module(r#"import "Cargo""#)]
#[case::network(r#"http("GET", "http://127.0.0.1:1/")"#)]
fn queries_cannot_reach_outside_the_document(#[case] program: &str) {
    let reply = run(&mut doc(), &["MD.QUERY", "d", program]);
    assert!(matches!(reply, Reply::Error(_)), "{reply:?}");
}

#[rstest]
#[case::looping("while(true): 1;")]
#[case::calling_itself("def f(x): f(x); | f(1)")]
#[case::waiting("until(false): 1;")]
fn runaway_queries_are_stopped(#[case] program: &str) {
    let started = std::time::Instant::now();
    let reply = run(&mut doc(), &["MD.QUERY", "d", program]);
    assert!(started.elapsed().as_secs() < 5);
    assert!(matches!(reply, Reply::Error(_)), "{reply:?}");
}

#[test]
fn documents_nested_too_deeply_are_refused() {
    let nested = format!("{} x", ">".repeat(100_000));
    let reply = run(&mut doc(), &["MD.SET", "n", &nested]);
    assert!(matches!(reply, Reply::Error(_)));
}

/// Documents of few headings, so that names come again, and of what may be taken
/// for one or hide one.
fn document() -> impl Strategy<Value = String> {
    let blocks = [
        "# A",
        "## B",
        "## A",
        "### C",
        "A\n===",
        "B\n---",
        "#A",
        "text",
        "- item",
        "> quote\n> # A",
        "    # A",
        "```\n## B\n```",
        "",
    ];
    let end = prop::sample::select(vec!["\n", "\n\n"]);
    let block = (prop::sample::select(blocks.to_vec()), end);
    prop::collection::vec(block, 0..12)
        .prop_map(|all| all.iter().flat_map(|(block, end)| [*block, *end]).collect())
}

/// Every section is a part of the document that begins with its heading.
fn check_sections(source: &str) {
    let parsed = Document::parse(source.to_string()).unwrap();
    assert_eq!(parsed.source(), source);

    for heading in parsed.headings() {
        let name = format!("{} {}", "#".repeat(heading.level.into()), heading.title);
        let section = parsed.section(&name).expect(&name);
        assert!(source.contains(section), "{name}");
        // A title of many lines is without what they are indented by.
        let first = section.lines().next().unwrap();
        assert!(
            first.contains(heading.title.lines().next().unwrap()),
            "{name}"
        );
    }
}

// Found at random before.
#[rstest]
#[case::title_of_many_lines("#A\n    # A\nA\n===\n")]
fn sections_are_parts_of_the_document(#[case] source: &str) {
    check_sections(source);
}

proptest! {
    #[test]
    fn a_document_is_kept_as_it_is_and_its_sections_are_parts_of_it(source in document()) {
        check_sections(&source);
    }

    #[test]
    fn what_is_appended_ends_the_section_and_nothing_else_changes(
        source in document(),
        name in prop::sample::select(vec!["A", "B", "## A", "### C", "Log"]),
    ) {
        let before = Document::parse(source).unwrap();
        let was_there = before.section(name).is_some();
        let after = Document::parse(before.appended(name, "- added")).unwrap();
        let section = after.section(name);
        prop_assert!(section.is_some_and(|s| s.ends_with("\n- added")), "{:?}", after.source());

        let titles = |d: &Document| -> Vec<_> {
            let headings = d.headings().iter();
            headings.map(|h| (h.level, h.title.clone())).collect()
        };
        let (old, new) = (titles(&before), titles(&after));
        prop_assert_eq!(new.len(), old.len() + usize::from(!was_there));
        prop_assert!(new.starts_with(&old));
    }
}
