mod common;

use common::{Client, start};
use mq_kv::server::Config;

#[test]
fn messages_reach_channel_and_pattern_subscribers() {
    let addr = start(Config::default);
    let (mut sub, mut publisher) = (Client::new(addr), Client::new(addr));
    assert_eq!(sub.run("SUBSCRIBE news"), "[subscribe news :1]");
    assert_eq!(sub.run("PSUBSCRIBE n*"), "[psubscribe n* :2]");
    assert_eq!(publisher.run("PUBLISH news hi"), ":2");
    assert_eq!(sub.read(), "[message news hi]");
    assert_eq!(sub.read(), "[pmessage n* news hi]");
    assert_eq!(publisher.run("PUBLISH other hi"), ":0");

    assert_eq!(publisher.run("PUBSUB CHANNELS"), "[news]");
    assert_eq!(
        publisher.run("PUBSUB NUMSUB news none"),
        "[news :1 none :0]"
    );
    assert_eq!(publisher.run("PUBSUB NUMPAT"), ":1");

    assert!(sub.run("GET k").starts_with("-ERR Can't execute 'get'"));
    assert_eq!(sub.run("PING"), "[pong ]");
    assert_eq!(sub.run("UNSUBSCRIBE"), "[unsubscribe news :1]");
    assert_eq!(sub.run("PUNSUBSCRIBE"), "[punsubscribe n* :0]");
    assert_eq!(sub.run("UNSUBSCRIBE"), "[unsubscribe $-1 :0]");
    assert_eq!(sub.run("GET k"), "$-1");
}

#[test]
fn a_gone_subscriber_is_forgotten() {
    let addr = start(Config::default);
    let mut sub = Client::new(addr);
    sub.run("SUBSCRIBE c");
    let mut publisher = Client::new(addr);
    drop(sub);
    publisher.until("PUBLISH c x", |r| r == ":0");
    assert_eq!(publisher.run("PUBSUB CHANNELS"), "[]");
}

#[test]
fn channels_need_permission() {
    let addr = start(Config::default);
    let mut admin = Client::new(addr);
    admin.run("ACL SETUSER bot on >pw ~* &bot:* +@all");
    let mut bot = Client::new(addr);
    bot.run("AUTH bot pw");
    assert_eq!(bot.run("PUBLISH bot:a x"), ":0");

    for denied in ["PUBLISH other x", "SUBSCRIBE bot:a other", "PSUBSCRIBE *"] {
        assert!(bot.run(denied).starts_with("-NOPERM"), "{denied}");
    }

    assert_eq!(bot.run("PSUBSCRIBE bot:*"), "[psubscribe bot:* :1]");
}

#[test]
fn replicas_subscribers_get_the_messages() {
    let primary = start(Config::default);
    let replica = start(Config::default);
    let mut sub = Client::new(replica);
    let mut r = Client::new(replica);
    r.run(&format!("REPLICAOF 127.0.0.1 {}", primary.port()));
    r.until("INFO replication", |v| v.contains("master_link_status:up"));
    sub.run("SUBSCRIBE c");
    Client::new(primary).run("PUBLISH c hi");
    assert_eq!(sub.read(), "[message c hi]");
}

#[test]
fn shard_channels_are_their_own() {
    let primary = start(Config::default);
    let replica = start(Config::default);
    let mut sub = Client::new(replica);
    let mut patterns = Client::new(replica);
    let mut r = Client::new(replica);
    r.run(&format!("REPLICAOF 127.0.0.1 {}", primary.port()));
    r.until("INFO replication", |v| v.contains("master_link_status:up"));

    assert_eq!(sub.run("SUBSCRIBE c"), "[subscribe c :1]");
    // Counted apart from the others.
    assert_eq!(sub.run("SSUBSCRIBE c"), "[ssubscribe c :1]");
    patterns.run("PSUBSCRIBE *");
    assert_eq!(r.run("PUBSUB SHARDCHANNELS"), "[c]");
    assert_eq!(r.run("PUBSUB SHARDNUMSUB c d"), "[c :1 d :0]");

    let mut publisher = Client::new(primary);
    publisher.run("SPUBLISH c shard");
    publisher.run("PUBLISH c plain");
    assert_eq!(sub.read(), "[smessage c shard]");
    assert_eq!(sub.read(), "[message c plain]");
    // A pattern does not see a shard channel.
    assert_eq!(patterns.read(), "[pmessage * c plain]");

    assert_eq!(sub.run("SUNSUBSCRIBE"), "[sunsubscribe c :0]");
    assert_eq!(r.run("SPUBLISH c x"), ":0");
    assert_eq!(sub.run("UNSUBSCRIBE"), "[unsubscribe c :0]");
}
