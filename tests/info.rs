//! What monitoring tools read from `INFO`.

mod common;

use common::{Client, start};
use mq_kv::server::Config;

#[test]
fn failures_refusals_and_expiry_are_counted() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    assert_eq!(client.run("SET s v EX 100"), "+OK");
    assert!(client.run("LPUSH s x").starts_with("-WRONGTYPE"));
    assert!(client.run("GET").starts_with("-ERR wrong number"));
    assert_eq!(client.run("HSET h f v"), ":1");
    assert_eq!(client.run("HEXPIRE h 100 FIELDS 1 f"), "[:1]");
    assert_eq!(client.run("ACL SETUSER u on >p ~mine:* +get"), "+OK");

    let mut other = Client::new(addr);
    assert!(other.run("AUTH u wrong").starts_with("-WRONGPASS"));
    assert_eq!(other.run("AUTH u p"), "+OK");
    assert!(other.run("SET mine:1 v").starts_with("-NOPERM"));
    assert!(other.run("GET theirs").starts_with("-NOPERM"));

    let commands = client.run("INFO commandstats");
    let line = |name: &str| {
        let prefix = format!("cmdstat_{name}:");
        let found = commands
            .split("\r\n")
            .find(|line| line.starts_with(&prefix));
        found
            .unwrap_or_else(|| panic!("{name} in {commands}"))
            .to_string()
    };
    assert!(line("lpush").ends_with("rejected_calls=0,failed_calls=1"));
    assert!(line("get").contains("calls=0,"), "{}", line("get"));
    assert!(line("get").ends_with("rejected_calls=2,failed_calls=0"));

    let stats = client.run("INFO stats");
    assert!(stats.contains("acl_access_denied_auth:1\r\n"), "{stats}");
    assert!(stats.contains("acl_access_denied_cmd:1\r\n"), "{stats}");
    assert!(stats.contains("acl_access_denied_key:1\r\n"), "{stats}");
    assert!(!stats.contains("total_reads_processed:0\r\n"));

    let keyspace = client.run("INFO keyspace");
    let ttl = keyspace.split("avg_ttl=").nth(1).unwrap();
    let ttl: u64 = ttl.split(',').next().unwrap().parse().unwrap();
    assert!((90_000..=100_000).contains(&ttl), "{keyspace}");
    assert!(
        keyspace.contains("keys_with_volatile_items=1"),
        "{keyspace}"
    );
    assert!(client.run("INFO server").contains("hz:10\r\n"));
}

#[test]
fn what_runs_in_a_transaction_is_counted() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    assert_eq!(client.run("MULTI"), "+OK");
    assert_eq!(client.run("SET s v"), "+QUEUED");
    assert_eq!(client.run("LPUSH s x"), "+QUEUED");
    assert_eq!(client.run("SET s w"), "+QUEUED");
    assert!(client.run("EXEC").contains("-WRONGTYPE"));

    let commands = client.run("INFO commandstats");
    let line = |name: &str| {
        let prefix = format!("cmdstat_{name}:calls=");
        let found = commands.split("\r\n").find(|l| l.starts_with(&prefix));
        found
            .unwrap_or_else(|| panic!("{name} in {commands}"))
            .to_string()
    };
    assert!(line("set").starts_with("cmdstat_set:calls=2,"));
    assert!(line("lpush").ends_with("rejected_calls=0,failed_calls=1"));
    assert!(line("exec").starts_with("cmdstat_exec:calls=1,"));
    // Not those of a transaction given up.
    assert_eq!(client.run("MULTI"), "+OK");
    assert_eq!(client.run("GET s"), "+QUEUED");
    assert_eq!(client.run("DISCARD"), "+OK");
    assert!(!client.run("INFO commandstats").contains("cmdstat_get:"));
}

#[test]
fn clients_tell_their_memory_and_subcommand() {
    let addr = start(Config::default);
    let mut client = Client::new(addr);
    assert_eq!(client.run("CLIENT SETNAME probe"), "+OK");
    assert_eq!(client.run("MULTI"), "+OK");
    assert_eq!(client.run("SET k value"), "+QUEUED");
    let mut other = Client::new(addr);
    let list = other.run("CLIENT LIST");
    let line = list.split('\n').find(|l| l.contains("name=probe")).unwrap();
    let field = |name: &str| {
        let prefix = format!("{name}=");
        line.split(' ')
            .find_map(|f| f.strip_prefix(&prefix))
            .unwrap()
    };
    assert_eq!(field("cmd"), "set");
    assert!(field("multi-mem").parse::<u64>().unwrap() > 0, "{line}");
    assert!(field("tot-mem").parse::<u64>().unwrap() > 0, "{line}");
    assert!(other.run("CLIENT INFO").contains("cmd=client|info "));
}
