//! Real servers, killed while in use. `scripts/faults.py` does the same at
//! random; what it finds is kept here as fixed steps.

mod common;

use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::{Client, temp};

/// One `mq-kv` process that keeps its port and AOF across restarts.
struct Node {
    addr: SocketAddr,
    aof: PathBuf,
    process: Option<Child>,
    options: [&'static str; 2],
}

impl Node {
    fn new(dir: &std::path::Path, name: &str) -> Self {
        // Free when asked, and taken again at once.
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        Self {
            addr,
            aof: dir.join(name),
            process: None,
            options: ["--sync-replicas", "1"],
        }
    }

    fn start(&mut self, primary: Option<SocketAddr>) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mq-kv"));
        command.arg("--aof").arg(&self.aof);
        command.args(self.options).args(["--sync-timeout", "5000"]);

        if let Some(primary) = primary {
            command.arg("--replicaof");
            command.args([primary.ip().to_string(), primary.port().to_string()]);
        }

        command.arg(self.addr.to_string()).stderr(Stdio::null());
        self.process = Some(command.spawn().unwrap());
        wait_until(|| std::net::TcpStream::connect(self.addr).is_ok());
    }

    /// Stops it answering without closing its connections, or lets it go on.
    fn signal(&self, signal: &str) {
        let id = self.process.as_ref().unwrap().id().to_string();
        let status = Command::new("kill").args([signal, &id]).status().unwrap();
        assert!(status.success());
    }

    /// As a crash would, with no chance to tidy up.
    fn kill(&mut self) {
        if let Some(mut process) = self.process.take() {
            process.kill().unwrap();
            process.wait().unwrap();
        }
    }

    fn client(&self) -> Client {
        Client::new(self.addr)
    }

    fn info(&self, field: &str) -> Option<String> {
        let info = self.client().run("INFO replication");
        let value = info.lines().find_map(|l| l.strip_prefix(field));
        value.map(String::from)
    }

    fn offset(&self) -> u64 {
        self.info("slave_repl_offset:").unwrap().parse().unwrap()
    }

    fn term(&self) -> u64 {
        self.info("master_repl_term:").unwrap().parse().unwrap()
    }

    fn up(&self) {
        wait_until(|| self.info("master_link_status:").is_some_and(|s| s == "up"));
    }

    fn follow(&self, primary: &Node) {
        let command = format!("REPLICAOF 127.0.0.1 {}", primary.addr.port());
        assert_eq!(self.client().run(&command), "+OK");
    }

    fn promote(&self) {
        assert_eq!(self.client().run("REPLICAOF NO ONE"), "+OK");
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

fn wait_until(done: impl Fn() -> bool) {
    let started = Instant::now();

    while !done() {
        assert!(started.elapsed() < Duration::from_secs(10), "timed out");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Writes `count` keys, each answered only once a replica has it.
fn write(node: &Node, prefix: &str, count: usize) {
    let mut client = node.client();

    for i in 0..count {
        // Refused until a replica is there.
        client.until(&format!("SET {prefix}:{i} {i}"), |r| r == "+OK");
    }
}

fn assert_has(node: &Node, prefix: &str, count: usize) {
    let mut client = node.client();

    for i in 0..count {
        assert_eq!(
            client.run(&format!("GET {prefix}:{i}")),
            i.to_string(),
            "{prefix}:{i}"
        );
    }
}

/// The index of the replica that has applied most, as an operator would pick.
fn most_advanced(nodes: &[&Node]) -> usize {
    (0..nodes.len())
        .max_by_key(|&i| (nodes[i].term(), nodes[i].offset()))
        .unwrap()
}

#[test]
fn a_replica_left_behind_by_a_failover_does_not_win_the_next() {
    let dir = temp("left-behind");
    let (mut p, mut a, mut b) = (
        Node::new(&dir, "p"),
        Node::new(&dir, "a"),
        Node::new(&dir, "b"),
    );
    p.start(None);
    a.start(Some(p.addr));
    b.start(Some(p.addr));
    a.up();
    b.up();
    // Far more than what follows the failover.
    write(&p, "first", 300);

    // `b` is never told of the new primary.
    p.kill();
    let (new, behind) = if most_advanced(&[&a, &b]) == 0 {
        (&mut a, &mut b)
    } else {
        (&mut b, &mut a)
    };
    new.promote();
    p.start(Some(new.addr));
    p.up();
    write(new, "second", 3);

    new.kill();
    let candidates = [&p, &*behind];
    let chosen = candidates[most_advanced(&candidates)];
    chosen.promote();

    // Reads wait for a replica, so give it one.
    let other = candidates.into_iter().find(|n| n.addr != chosen.addr);
    other.unwrap().follow(chosen);
    other.unwrap().up();
    assert_has(chosen, "first", 300);
    assert_has(chosen, "second", 3);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_restarted_without_its_primary_still_reports_how_far_it_got() {
    let dir = temp("restarted-alone");
    let (mut p, mut r) = (Node::new(&dir, "p"), Node::new(&dir, "r"));
    p.start(None);
    r.start(Some(p.addr));
    r.up();
    write(&p, "k", 20);
    let had = r.offset();

    p.kill();
    r.kill();
    r.start(Some(p.addr));
    assert!(r.offset() >= had, "{} after {had}", r.offset());

    // Following another dead server loses nothing either.
    r.follow(&p);
    assert!(r.offset() >= had);

    // Promoted, it numbers on from there.
    r.promote();
    let new: u64 = r.info("master_repl_offset:").unwrap().parse().unwrap();
    assert!(new > had);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replaced_primary_takes_no_more_writes() {
    let dir = temp("replaced");
    let (mut p, mut a, mut b) = (
        Node::new(&dir, "p"),
        Node::new(&dir, "a"),
        Node::new(&dir, "b"),
    );
    p.start(None);
    a.start(Some(p.addr));
    b.start(Some(p.addr));
    a.up();
    b.up();
    write(&p, "old", 3);

    // `p` is alive and has not been told.
    a.promote();
    assert_eq!(a.term(), 1);
    b.follow(&a);
    b.up();
    assert_eq!(b.term(), 1);
    write(&a, "new", 3);

    // A node with data of the new term finds the old primary.
    b.follow(&p);
    wait_until(|| p.info("master_replaced:").is_some_and(|v| v == "1"));
    assert!(p.client().run("SET k v").starts_with("-READONLY"));
    // It is not followed, and nothing was lost by trying.
    assert_eq!(p.term(), 0);
    assert_eq!(b.term(), 1);
    assert_eq!(b.client().run("DBSIZE"), ":6");

    p.kill();
    p.start(None);
    assert!(p.client().run("SET k v").starts_with("-READONLY"));

    // Taking over again is a term of its own.
    p.promote();
    assert_eq!(p.term(), 2);
    b.up();
    write(&p, "after", 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[cfg(unix)]
fn a_primary_cut_off_from_its_group_stops_serving() {
    let dir = temp("cut-off");
    let mut nodes = ["p", "a", "b"].map(|name| Node::new(&dir, name));

    for node in &mut nodes {
        node.options = ["--group-size", "3"];
    }

    let [mut p, mut a, mut b] = nodes;
    p.start(None);
    // Alone, it does not know what the others hold.
    assert!(p.client().run("GET k").starts_with("-NOQUORUM"));
    a.start(Some(p.addr));
    b.start(Some(p.addr));
    a.up();
    b.up();
    write(&p, "k", 3);

    // Two of three are enough.
    a.signal("-STOP");
    std::thread::sleep(Duration::from_millis(1500));
    write(&p, "more", 3);
    assert_has(&p, "k", 3);

    // Their connections stay open, as across a broken network.
    b.signal("-STOP");
    let mut client = p.client();
    client.until("GET k:0", |r| r.starts_with("-NOQUORUM"));
    assert!(client.run("SET k v").starts_with("-NOQUORUM"));
    assert_eq!(p.info("master_quorum:").unwrap(), "0");

    b.signal("-CONT");
    client.until("GET k:0", |r| r == "0");
    a.signal("-CONT");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[cfg(unix)]
fn a_primary_that_was_paused_does_not_answer_with_old_data() {
    let dir = temp("paused");
    let mut nodes = ["p", "a", "b"].map(|name| Node::new(&dir, name));

    for node in &mut nodes {
        node.options = ["--group-size", "3"];
    }

    let [mut p, mut a, mut b] = nodes;
    p.start(None);
    a.start(Some(p.addr));
    b.start(Some(p.addr));
    a.up();
    b.up();
    let mut before = p.client();
    before.until("SET k old", |r| r == "+OK");

    // Replaced while it cannot notice.
    p.signal("-STOP");
    std::thread::sleep(Duration::from_millis(1200));
    a.promote();
    b.follow(&a);
    b.up();
    a.client().until("SET k new", |r| r == "+OK");

    before.send("GET k");
    p.signal("-CONT");
    assert!(before.read().starts_with("-NOQUORUM"));
    assert_eq!(a.client().run("GET k"), "new");
    std::fs::remove_dir_all(dir).unwrap();
}
