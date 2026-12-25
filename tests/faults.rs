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
    options: Vec<String>,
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
            options: ["--sync-replicas", "1"].map(String::from).to_vec(),
        }
    }

    fn start(&mut self, primary: Option<SocketAddr>) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mq-kv"));
        command.arg("--aof").arg(&self.aof);
        command.args(&self.options).args(["--sync-timeout", "5000"]);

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
        node.options = ["--group-size", "3"].map(String::from).to_vec();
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
        node.options = ["--group-size", "3"].map(String::from).to_vec();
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

/// Three servers that choose their primary themselves, not yet started.
fn group(dir: &std::path::Path) -> [Node; 3] {
    let mut nodes = ["a", "b", "c"].map(|name| Node::new(dir, name));
    let members: Vec<String> = nodes.iter().map(|n| n.addr.to_string()).collect();

    for node in &mut nodes {
        node.options = vec!["--group".into(), members.join(",")];
    }

    nodes
}

/// The index of the running server that is the primary and may answer.
fn elected(nodes: &[Node]) -> usize {
    let leads = |n: &Node| {
        n.process.is_some()
            && n.info("role:").is_some_and(|r| r == "master")
            && n.info("master_quorum:").is_some_and(|q| q == "1")
    };
    wait_until(|| nodes.iter().any(leads));
    nodes.iter().position(leads).unwrap()
}

#[test]
fn a_group_replaces_a_lost_primary_by_itself() {
    let dir = temp("elects");
    let mut nodes = group(&dir);

    for node in &mut nodes {
        node.start(None);
    }

    let first = elected(&nodes);
    write(&nodes[first], "first", 50);
    let term = nodes[first].term();
    nodes[first].kill();

    let second = elected(&nodes);
    assert!(nodes[second].term() > term);
    assert_has(&nodes[second], "first", 50);
    write(&nodes[second], "second", 50);

    // The old one comes back as a replica, with what it missed.
    nodes[first].start(None);
    nodes[first].up();
    assert!(
        nodes[first]
            .client()
            .run("SET k v")
            .starts_with("-READONLY")
    );
    assert_has(&nodes[first], "second", 50);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn one_server_of_three_never_leads() {
    let dir = temp("minority");
    let mut nodes = group(&dir);
    nodes[0].start(None);
    // Several times as long as an election takes to be called.
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(nodes[0].info("role:").unwrap(), "slave");
    // Nor does it bring the others a newer term when they are back.
    assert_eq!(nodes[0].info("group_heard_term:").unwrap(), "0");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_vote_is_given_once_a_term_and_only_to_data_as_new() {
    let dir = temp("votes");
    let mut nodes = group(&dir);
    let (b, c) = (nodes[1].addr, nodes[2].addr);
    nodes[0].start(None);
    let ask = |node: &Node, term: u64, who: SocketAddr, data: u64| {
        node.client()
            .run(&format!("VOTE {term} {who} {data} 0 VOTE"))
    };
    // It may have been in touch with a primary until just now.
    assert_eq!(ask(&nodes[0], 7, b, 0), "[0 0]");
    std::thread::sleep(Duration::from_millis(1600));

    assert_eq!(ask(&nodes[0], 7, b, 0), "[1 7]");
    assert_eq!(ask(&nodes[0], 7, c, 0), "[0 7]");
    assert_eq!(ask(&nodes[0], 6, c, 0), "[0 7]");

    // Remembered across a crash.
    nodes[0].kill();
    nodes[0].start(None);
    std::thread::sleep(Duration::from_millis(1600));
    assert_eq!(ask(&nodes[0], 7, c, 0), "[0 7]");
    assert_eq!(ask(&nodes[0], 7, b, 0), "[1 7]");

    // With data of term 3, nothing older will do, however new the election.
    nodes[0].kill();
    let position = nodes[0].aof.with_file_name("a.position");
    std::fs::write(position, format!("{:020} {:020}\n", 3, 5)).unwrap();
    nodes[0].start(None);
    std::thread::sleep(Duration::from_millis(1600));
    assert_eq!(ask(&nodes[0], 8, c, 2), "[0 8]");
    assert_eq!(ask(&nodes[0], 8, c, 3), "[0 8]");
    assert_eq!(ask(&nodes[0], 8, c, 4), "[1 8]");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_server_that_connects_again_is_not_counted_twice() {
    let dir = temp("twice");
    let mut nodes = group(&dir);
    nodes[0].start(None);
    nodes[1].start(None);
    let leader = elected(&nodes);
    let sync = format!("SYNC {} {}", nodes[leader].term(), nodes[2].addr);
    let (mut old, mut new) = (nodes[leader].client(), nodes[leader].client());
    old.send(&sync);
    wait_until(|| nodes[leader].info("connected_slaves:").unwrap() == "2");
    new.send(&sync);
    assert!(old.closed());
    assert_eq!(nodes[leader].info("connected_slaves:").unwrap(), "2");
    // Someone from outside does not count at all.
    let stranger = nodes[leader].client().run("SYNC 1 127.0.0.1:1");
    assert!(stranger.starts_with("-ERR not in the same group"));
    std::fs::remove_dir_all(dir).unwrap();
}
