//! What changing users does to connections already open.

mod common;

use common::{Client, start, temp};
use mq_kv::server::Config;

fn with_password(file: std::path::PathBuf) -> std::net::SocketAddr {
    start(move || Config {
        password: Some("root".into()),
        acl_file: Some(file),
        ..Config::default()
    })
}

#[test]
fn loading_a_file_without_default_keeps_the_password() {
    let file = temp("acl-load").join("users.acl");
    std::fs::write(&file, "user bot on >pw ~bot:* +@read\n").unwrap();
    let addr = with_password(file);

    let mut admin = Client::new(addr);
    assert_eq!(admin.run("AUTH root"), "+OK");
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    assert!(Client::new(addr).run("GET a").starts_with("-NOAUTH"));

    // The same for a password set while running.
    assert_eq!(admin.run("CONFIG SET requirepass other"), "+OK");
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    let mut client = Client::new(addr);
    assert!(client.run("GET a").starts_with("-NOAUTH"));
    assert_eq!(client.run("AUTH other"), "+OK");
}

#[test]
fn those_who_may_no_longer_listen_are_closed() {
    let addr = with_password(temp("acl-revoke").join("users.acl"));
    let mut admin = Client::new(addr);
    admin.run("AUTH root");

    let rules = "on >pw &news.* +@pubsub +monitor";
    let listen = |admin: &mut Client, name: &str, command: &str| {
        admin.run(&format!("ACL SETUSER {name} {rules}"));
        let mut client = Client::new(addr);
        client.run(&format!("AUTH {name} pw"));
        client.run(command);
        client
    };

    let mut channel = listen(&mut admin, "a", "SUBSCRIBE news.x");
    let mut pattern = listen(&mut admin, "b", "PSUBSCRIBE news.*");
    let mut monitor = listen(&mut admin, "c", "MONITOR");
    let mut kept = listen(&mut admin, "d", "SUBSCRIBE news.x");

    admin.run("ACL SETUSER a resetchannels");
    admin.run("ACL SETUSER b off");
    admin.run("ACL SETUSER c -monitor");
    admin.run("ACL SETUSER d &more");

    assert!(channel.closed());
    assert!(pattern.closed());
    assert!(monitor.closed());
    admin.run("PUBLISH news.x hello");
    assert_eq!(kept.read(), "[message news.x hello]");
}

#[test]
fn a_role_gives_what_it_allows_to_all_who_have_it() {
    let file = temp("acl-roles").join("users.acl");
    let addr = with_password(file.clone());
    let mut admin = Client::new(addr);
    admin.run("AUTH root");
    admin.run("SET shared:a 1");
    admin.run("SET own:a 1");
    assert_eq!(admin.run("ACL SETROLE reader +get ~shared:*"), "+OK");
    assert_eq!(
        admin.run("ACL SETUSER bot on >pw +strlen ~own:* role=reader"),
        "+OK"
    );

    let mut bot = Client::new(addr);
    bot.run("AUTH bot pw");
    assert_eq!(bot.run("STRLEN own:a"), ":1");
    assert_eq!(bot.run("GET shared:a"), "1");
    // The commands of one do not go with the keys of the other.
    assert!(bot.run("GET own:a").starts_with("-NOPERM"));
    assert!(bot.run("STRLEN shared:a").starts_with("-NOPERM"));
    assert!(bot.run("ACL ROLES").starts_with("-NOPERM"));

    // Changing it reaches connections already open.
    admin.run("ACL SETROLE reader +strlen");
    assert_eq!(bot.run("STRLEN shared:a"), ":1");
    admin.run("ACL SETROLE reader -get");
    assert!(bot.run("GET shared:a").starts_with("-NOPERM"));

    // It cannot be taken from under a user, and is there after a reload.
    assert!(admin.run("ACL DELROLE reader").starts_with("-ERR"));
    assert_eq!(admin.run("ACL SAVE"), "+OK");
    let before = admin.run("ACL LIST");
    admin.run("ACL SETUSER bot resetroles");
    assert!(bot.run("STRLEN shared:a").starts_with("-NOPERM"));
    assert_eq!(admin.run("ACL DELROLE reader"), ":1");
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    assert_eq!(admin.run("ACL LIST"), before);
    assert_eq!(bot.run("STRLEN shared:a"), ":1");

    // A role may come after those who have it, but has to be there.
    std::fs::write(&file, "user bot on >pw role=late\nrole late +get ~*\n").unwrap();
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    assert_eq!(bot.run("GET own:a"), "1");

    for broken in ["user bot on role=none\n", "role a +get\nrole a +set\n"] {
        std::fs::write(&file, broken).unwrap();
        assert!(admin.run("ACL LOAD").starts_with("-ERR"), "{broken}");
        assert_eq!(bot.run("GET own:a"), "1");
    }
}

#[test]
fn a_name_refused_to_a_user_is_not_given_back_by_a_role() {
    let addr = with_password(temp("acl-roles-basic").join("users.acl"));
    let mut admin = Client::new(addr);
    admin.run("AUTH root");
    admin.run("ACL SETROLE empty");
    admin.run("ACL SETROLE two db=2 +get ~*");
    admin.run("ACL SETUSER bot on >pw -echo db=0 role=empty,two");

    let mut bot = Client::new(addr);
    bot.run("AUTH bot pw");
    assert!(bot.run("ECHO hi").starts_with("-NOPERM"));
    assert_eq!(bot.run("PING"), "+PONG");
    assert!(bot.run("GET a").starts_with("-NOPERM"));
    assert_eq!(bot.run("SELECT 2"), "+OK");
    assert_eq!(bot.run("GET a"), "$-1");
    assert!(bot.run("SELECT 1").starts_with("-NOPERM"));
}

#[test]
fn channels_may_each_come_from_another_role() {
    let addr = with_password(temp("acl-roles-channels").join("users.acl"));
    let mut admin = Client::new(addr);
    admin.run("AUTH root");
    admin.run("ACL SETROLE news +subscribe &news");
    admin.run("ACL SETUSER bot on >pw +subscribe &own role=news");

    let mut bot = Client::new(addr);
    bot.run("AUTH bot pw");
    bot.run("SUBSCRIBE own");
    bot.run("SUBSCRIBE news");
    admin.run("ACL SETUSER bot +get");
    admin.run("PUBLISH news hello");
    assert_eq!(bot.read(), "[message news hello]");
    admin.run("ACL SETROLE news resetchannels");
    assert!(bot.closed());
}

#[test]
fn keys_may_be_only_read_or_only_written() {
    let file = temp("acl-access").join("users.acl");
    let addr = with_password(file);
    let mut admin = Client::new(addr);
    admin.run("AUTH root");
    admin.run("MSET in:a 1 out:a 1 log:a 1");
    let rules = "on >pw +@all -@admin %R~in:* %W~out:* (+append ~log:*)";
    assert_eq!(admin.run(&format!("ACL SETUSER bot {rules}")), "+OK");
    // Written to the file and read back, it is the same.
    let before = admin.run("ACL LIST");
    assert_eq!(admin.run("ACL SAVE"), "+OK");
    assert_eq!(admin.run("ACL LOAD"), "+OK");
    assert_eq!(admin.run("ACL LIST"), before);

    let mut bot = Client::new(addr);
    bot.run("AUTH bot pw");

    for allowed in [
        "GET in:a",
        "SET out:a 1",
        "COPY in:a out:b",
        "TYPE out:a",
        "APPEND log:a x",
        "SORT in:none STORE out:s",
        "GETRANGE in:a 0 -1",
        "EXEC",
    ] {
        assert!(!bot.run(allowed).starts_with("-NOPERM"), "{allowed}");
    }

    for refused in [
        "SET in:a 1",
        "GET out:a",
        "SET out:a 1 GET",
        "GETDEL out:a",
        "INCR out:a",
        "COPY out:a in:b",
        "RENAME in:a out:c",
        "MGET in:a out:a",
        "GET log:a",
        "SET log:a 1",
        "SORT in:none BY x* STORE out:s",
    ] {
        assert!(bot.run(refused).starts_with("-NOPERM"), "{refused}");
    }

    // A broken list of rules changes nothing.
    assert!(admin.run("ACL SETUSER bot (+get ~*").starts_with("-ERR"));
    assert_eq!(admin.run("ACL LIST"), before);

    // Of several refusals, the one that comes closest is told.
    admin.run("ACL SETUSER two on >pw +get ~a (+set ~b) (+strlen ~* db=1)");
    let mut two = Client::new(addr);
    two.run("AUTH two pw");
    assert!(two.run("GET b").contains("access a key"));
    assert!(two.run("STRLEN a").contains("'strlen' command"));
}
