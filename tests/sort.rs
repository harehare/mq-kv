//! What `SORT` may reach, and what of it is logged.

use mq_kv::acl::Acl;
use mq_kv::command::table;
use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;

fn args(line: &str) -> Vec<Vec<u8>> {
    line.split(' ').map(|a| a.as_bytes().to_vec()).collect()
}

fn allowed(acl: &Acl, line: &str) -> bool {
    let args = args(line);
    let spec = table::lookup(&args[0]).unwrap();
    acl.check("u", spec, mq_kv::db::DbIndex::FIRST, &args)
        .is_ok()
}

#[test]
fn patterns_need_a_user_of_every_key() {
    let mut acl = Acl::default();
    let rules = ["on", "nopass", "+@all", "~mine:*"].map(String::from);
    acl.set_user("u", &rules).unwrap();

    assert!(allowed(&acl, "SORT mine:a"));
    assert!(allowed(&acl, "SORT mine:a STORE mine:b"));
    // Sorting by nothing reads nothing else.
    assert!(allowed(&acl, "SORT mine:a BY nosort"));

    for line in [
        "SORT other",
        "SORT mine:a STORE other",
        "SORT mine:a BY secret:*",
        "SORT mine:a BY mine:*",
        "SORT mine:a GET secret:*",
        "SORT mine:a GET #",
        "SORT_RO mine:a GET secret:*",
        // A pattern spelled like an option does not hide what follows.
        "SORT mine:a BY STORE GET secret:*",
    ] {
        assert!(!allowed(&acl, line), "{line}");
    }

    acl.set_user("u", &["~*".to_string()]).unwrap();
    assert!(allowed(&acl, "SORT mine:a BY secret:* GET secret:*"));
}

#[test]
fn what_store_logs_makes_the_same_list_without_the_other_keys() {
    let (mut db, mut replayed) = (Db::new(), Db::new());
    let run = |db: &mut Db, args: &[Vec<u8>], log: &mut Log| {
        command::execute(&mut Context::new(db, 1, log), args)
    };

    // Enough to be logged in parts, after replacing what was there.
    let mut lines = vec!["SET out text".to_string(), "SET w_0 first".to_string()];
    lines.extend((0..3000).map(|i| format!("RPUSH l {i}")));

    for line in &lines {
        run(&mut db, &args(line), &mut Log::default());
    }

    run(&mut replayed, &args("SET out text"), &mut Log::default());

    let mut log = Log::recording();
    let reply = run(&mut db, &args("SORT l GET # GET w_* STORE out"), &mut log);
    assert_eq!(reply, Reply::Int(6000));

    for command in log.take() {
        let reply = run(&mut replayed, &command.args, &mut Log::default());
        assert!(!matches!(reply, Reply::Error(_)), "{reply:?}");
    }

    let range = args("LRANGE out 0 -1");
    let list = run(&mut db, &range, &mut Log::default());
    assert_eq!(list, run(&mut replayed, &range, &mut Log::default()));
}
