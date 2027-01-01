//! Real servers, killed while in use. `scripts/faults.py` does the same at
//! random; what it finds is kept here as fixed steps.

// Servers are made to stand still with signals.
#![cfg(unix)]

mod common;

use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use common::{Client, free_addr, starting, temp};

/// One `mq-kv` process that keeps its port and AOF across restarts.
struct Node {
    addr: SocketAddr,
    aof: PathBuf,
    process: Option<Child>,
    options: Vec<String>,
}

impl Node {
    fn new(dir: &std::path::Path, name: &str) -> Self {
        let addr = free_addr();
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

        let log = File::options()
            .create(true)
            .append(true)
            .open(self.log())
            .unwrap();
        command.arg(self.addr.to_string()).stderr(log);
        let alone = starting();
        self.process = Some(command.spawn().unwrap());
        drop(alone);
        wait_until(|| std::net::TcpStream::connect(self.addr).is_ok());
    }

    /// What it said, over all its runs.
    fn log(&self) -> PathBuf {
        self.aof.with_extension("log")
    }

    /// Stops it answering without closing its connections, or lets it go on.
    fn signal(&self, signal: &str) {
        let id = self.process.as_ref().unwrap().id().to_string();
        let _alone = starting();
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

    /// A number from `INFO stats`.
    fn stat(&self, field: &str) -> u64 {
        let info = self.client().run("INFO stats");
        let value = info.lines().find_map(|l| l.strip_prefix(field));
        value.unwrap().parse().unwrap()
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
        let ended = self.process.as_mut().map(|p| p.try_wait());
        self.kill();

        if std::thread::panicking() {
            let log = std::fs::read_to_string(self.log()).unwrap_or_default();
            eprintln!("{} at {}, {ended:?}:\n{log}", self.aof.display(), self.addr);
        }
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
    // Connecting again takes back what changes no data at the end, such as a
    // `GETACK`, but nothing from before a write.
    write(&p, "last", 1);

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
fn the_log_itself_says_how_far_it_goes() {
    // Under `always` the position beside it is not synced, so a power cut may
    // leave an older one, or none.
    let dir = temp("position-in-log");
    let (mut p, mut r) = (Node::new(&dir, "p"), Node::new(&dir, "r"));

    for node in [&mut p, &mut r] {
        node.options
            .extend(["--appendfsync", "always"].map(String::from));
    }

    p.start(None);
    r.start(Some(p.addr));
    r.up();
    write(&p, "k", 20);
    let had = r.offset();
    write(&p, "last", 1);
    wait_until(|| r.offset() > had);
    let had = r.offset();
    p.kill();
    r.kill();

    let mut position = r.aof.clone().into_os_string();
    position.push(".position");

    let report = mq_kv::aof::check(&r.aof).unwrap();
    assert!(report.damage.is_none(), "{report}");

    // A rewrite, which holds only data, is given it again.
    r.start(Some(p.addr));
    assert_eq!(
        r.client().run("BGREWRITEAOF"),
        "+Background append only file rewriting started"
    );
    wait_until(|| {
        let info = r.client().run("INFO persistence");
        info.contains("aof_rewrite_in_progress:0")
    });
    r.kill();

    // Lost, and then as it was some writes ago.
    for stale in [
        None,
        Some(format!("{:020} {:020} {:020} {:020}\n", 0, 1, 0, 1)),
    ] {
        match stale {
            Some(line) => std::fs::write(&position, line).unwrap(),
            None => std::fs::remove_file(&position).unwrap(),
        }

        r.start(Some(p.addr));
        // All but what changes no data at the end, such as a `PING`.
        assert!(r.offset() + 200 >= had, "{} after {had}", r.offset());
        r.kill();
    }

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
fn a_group_hands_over_when_told() {
    let dir = temp("hands-over");
    let mut nodes = group(&dir);

    for node in &mut nodes {
        node.start(None);
    }

    let mut old = elected(&nodes);
    let (mut written, mut lost) = (0, 0);

    for _ in 0..4 {
        let replicas: Vec<usize> = (0..3).filter(|&i| i != old).collect();
        replicas.iter().for_each(|&i| nodes[i].up());
        let new = replicas[1];
        let (addr, target) = (nodes[old].addr, nodes[new].addr);
        let (term, mut reader) = (nodes[old].term(), nodes[old].client());
        let copies = |i: usize| nodes[i].stat("sync_full:");
        let copied: u64 = (0..3).map(copies).sum();

        // Counts what was answered: each must be there, and nothing else.
        let writers: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(move || {
                    let mut client = Client::new(addr);

                    for n in 0.. {
                        // Cut off with a command on its way, which may have run.
                        let Some(reply) = client.try_run("INCR n") else {
                            return (n, 1);
                        };

                        if !reply.starts_with(':') {
                            // It did not run, and tells where to go.
                            assert!(reply.starts_with("-READONLY"), "{reply}");
                            assert!(reply.contains(&target.to_string()), "{reply}");
                            return (n, 0);
                        }
                    }

                    unreachable!()
                })
            })
            .collect();

        std::thread::sleep(Duration::from_millis(100));
        let begun = Instant::now();
        let failover = format!("FAILOVER TO 127.0.0.1 {} TIMEOUT 5000", target.port());
        assert_eq!(nodes[old].client().run(&failover), "+OK");
        for (answered, unknown) in writers.into_iter().map(|w| w.join().unwrap()) {
            written += answered;
            lost += unknown;
        }

        assert_eq!(elected(&nodes), new);
        // Voters would not have listened to anyone yet.
        assert!(begun.elapsed() < Duration::from_millis(1400));

        assert_eq!(nodes[new].term(), term + 1);
        let n: i32 = nodes[new].client().run("GET n").parse().unwrap();
        assert!(
            (written..=written + lost).contains(&n),
            "{n} {written} {lost}"
        );
        (written, lost) = (n, 0);
        assert!(reader.closed());
        assert_eq!(
            nodes[old].info("master_failover_state:").unwrap(),
            "no-failover"
        );
        replicas
            .iter()
            .filter(|&&i| i != new)
            .for_each(|&i| nodes[i].up());
        nodes[old].up();
        assert_eq!((0..3).map(copies).sum::<u64>(), copied);
        old = new;
    }

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_group_can_hand_over_back_and_forth_at_once() {
    let dir = temp("hands-back");
    let mut nodes = group(&dir);

    for node in &mut nodes {
        node.start(None);
    }

    let first = elected(&nodes);
    let second = (first + 1) % 3;

    for (from, to) in [(first, second), (second, first)].repeat(2) {
        (0..3).filter(|&i| i != from).for_each(|i| nodes[i].up());
        let failover = format!("FAILOVER TO 127.0.0.1 {}", nodes[to].addr.port());
        nodes[from].client().until(&failover, |r| r == "+OK");
        wait_until(|| nodes[to].info("role:").unwrap() == "master");
        assert_eq!(elected(&nodes), to);
    }

    // Nothing that was begun for an earlier primary disturbs the links.
    (0..3).filter(|&i| i != first).for_each(|i| nodes[i].up());
    let lost = || {
        let logs = nodes.iter().map(|n| std::fs::read_to_string(n.log()));
        let lost = logs.map(|log| log.unwrap().matches("lost the primary").count());
        lost.sum::<usize>()
    };
    let before = lost();
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(lost(), before);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_group_elects_another_if_the_one_chosen_is_gone() {
    let dir = temp("hands-over-to-none");
    let mut nodes = group(&dir);

    for node in &mut nodes {
        node.start(None);
    }

    let old = elected(&nodes);
    let replicas: Vec<usize> = (0..3).filter(|&i| i != old).collect();
    replicas.iter().for_each(|&i| nodes[i].up());
    let (chosen, other) = (replicas[0], replicas[1]);
    let term = nodes[old].term();

    // One that is behind is waited for, but not for ever.
    nodes[chosen].signal("-STOP");
    let mut admin = nodes[old].client();
    write(&nodes[old], "k", 5);
    let failover = format!("FAILOVER TO 127.0.0.1 {}", nodes[chosen].addr.port());
    assert_eq!(admin.run(&format!("{failover} TIMEOUT 300")), "+OK");
    assert_eq!(nodes[old].client().run("SET held 1"), "+OK");
    assert_eq!(nodes[old].term(), term);

    // The same when another takes over meanwhile: nothing is left waiting.
    assert_eq!(admin.run(&failover), "+OK");
    let mut writer = nodes[old].client();
    writer.send("SET late 1");
    nodes[old].signal("-STOP");
    nodes[chosen].signal("-CONT");
    wait_until(|| [chosen, other].iter().any(|&i| nodes[i].term() > term));
    nodes[old].signal("-CONT");
    assert!(writer.closed());
    nodes[old].up();
    assert_eq!(
        nodes[old].info("master_failover_state:").unwrap(),
        "no-failover"
    );
    let new = elected(&nodes);
    assert_eq!(nodes[new].client().run("EXISTS late held"), ":1");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn only_the_primary_itself_can_hand_over() {
    let dir = temp("hands-over-wrong");
    let mut nodes = group(&dir);

    for node in &mut nodes {
        node.start(None);
    }

    let old = elected(&nodes);
    let replicas: Vec<usize> = (0..3).filter(|&i| i != old).collect();
    replicas.iter().for_each(|&i| nodes[i].up());
    let (a, b, term) = (&nodes[replicas[0]], &nodes[replicas[1]], nodes[old].term());
    let (me, leader) = (b.addr, nodes[old].addr);
    let no = format!("[0 {term}]");

    // Late, early, or from another.
    for (term, from) in [(term - 1, leader), (term + 1, leader), (term, me)] {
        let reply = a.client().run(&format!("LEADER {term} {from} STAND"));
        assert_eq!(reply, no);
    }

    // One that leads does not give a vote for having stopped.
    let vote = format!("VOTE {} {me} {term} {} HANDOVER", term + 1, u64::MAX);
    assert_eq!(nodes[old].client().run(&vote), no);
    let mut client = nodes[old].client();
    assert!(
        client
            .run("FAILOVER TO 127.0.0.1 1 TIMEOUT 9 FORCE")
            .contains("FORCE")
    );
    assert!(
        client
            .run("FAILOVER TO 127.0.0.1 1")
            .contains("not a replica")
    );
    assert!(a.client().run("FAILOVER").contains("not valid"));
    assert_eq!(elected(&nodes), old);
    assert_eq!(nodes[old].term(), term);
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

/// A primary and a replica that answer without waiting for each other.
fn pair(dir: &std::path::Path) -> [Node; 2] {
    ["a", "b"].map(|name| {
        let mut node = Node::new(dir, name);
        node.options = Vec::new();
        node
    })
}

/// Waits until both hold the same under `keys`.
fn assert_same(a: &Node, b: &Node, reads: &[String]) {
    let all = |n: &Node| {
        let mut client = n.client();
        reads.iter().map(|r| client.run(r)).collect::<Vec<_>>()
    };
    let wanted = all(a);
    let started = Instant::now();

    while all(b) != wanted && started.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(50));
    }

    for ((read, got), wanted) in reads.iter().zip(all(b)).zip(wanted) {
        assert!(got == wanted, "{read}: {got:.60} for {wanted:.60}");
    }
}

/// Has `replica`, which holds nothing, follow `primary`, and stops it before it
/// has been sent everything.
fn stop_while_copied_to(replica: &mut Node, primary: &Node) {
    let copying = || primary.info("slaves_being_copied_to:").unwrap() == "1";

    for _ in 0..10 {
        replica.follow(primary);
        wait_until(|| {
            copying()
                || replica
                    .info("master_link_status:")
                    .is_some_and(|s| s == "up")
        });
        replica.signal("-STOP");
        // What sockets hold may still go out.
        std::thread::sleep(Duration::from_millis(50));

        if copying() {
            return;
        }

        // It was done already, if this test had to wait for its turn.
        replica.kill();
        std::fs::remove_file(&replica.aof).unwrap();
        replica.start(None);
    }

    panic!("every copy was over too soon");
}

#[test]
fn a_copy_takes_in_what_changes_meanwhile() {
    let dir = temp("copying");
    let [mut a, mut b] = pair(&dir);
    a.start(None);
    b.start(None);
    let mut client = a.client();
    let large = "x".repeat(20_000);

    // Far more than is sent ahead and than sockets hold.
    for i in 0..2000 {
        client.run(&format!("SET large:{i} {large}"));
    }

    // Spread over the slots, so that some are sent early and some late.
    for i in 0..200 {
        client.run(&format!("SET n:{i} {i}"));
        client.run(&format!("RPUSH l:{i} a b c d e f"));
    }

    stop_while_copied_to(&mut b, &a);

    for i in 0..200 {
        let next = (i + 1) % 200;
        client.run(&format!("INCR n:{i}"));
        client.run(&format!("LMOVE l:{i} l:{next} LEFT RIGHT"));
        // Needs both keys; one may have been sent and the other not.
        client.run(&format!("RENAME n:{i} m:{i}"));
        client.run(&format!("INCR m:{i}"));
        client.run("MULTI");
        client.run(&format!("RPUSH l:{i} in-transaction"));
        client.run(&format!("COPY l:{i} c:{i}"));
        client.run(&format!("RPUSH l:{i} after"));
        client.run("EXEC");
    }

    assert_eq!(a.info("slaves_being_copied_to:").unwrap(), "1");
    b.signal("-CONT");
    b.up();

    let reads: Vec<String> = (0..200)
        .flat_map(|i| {
            let get = ["n", "m"].map(|k| format!("GET {k}:{i}"));
            let range = ["l", "c"].map(|k| format!("LRANGE {k}:{i} 0 -1"));
            get.into_iter().chain(range)
        })
        .chain(["DBSIZE".into()])
        .collect();
    assert_same(&a, &b, &reads);

    // And what the replica logged of it is the same again.
    b.kill();
    b.start(None);
    assert_same(&a, &b, &reads);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_flush_during_a_copy_leaves_nothing_behind() {
    let dir = temp("flushing");
    let [mut a, mut b] = pair(&dir);
    a.start(None);
    b.start(None);
    let mut client = a.client();
    let large = "x".repeat(20_000);

    for i in 0..2000 {
        client.run(&format!("SET large:{i} {large}"));
    }

    stop_while_copied_to(&mut b, &a);
    client.run("FLUSHALL");
    client.run("SET after 1");
    b.signal("-CONT");
    b.up();
    assert_same(&a, &b, &["DBSIZE".into(), "GET after".into()]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_away_for_a_moment_gets_only_what_it_missed() {
    let dir = temp("missed");
    let [mut a, mut b] = pair(&dir);
    a.start(None);
    b.start(Some(a.addr));
    b.up();
    let mut client = a.client();
    client.run("RPUSH l 1 2 3");
    wait_until(|| b.client().run("LLEN l") == ":3");

    for restart in [true, false] {
        if restart {
            b.kill();
        } else {
            // The same process, over a new connection.
            b.follow(&a);
        }

        client.run("RPUSH l more");

        if restart {
            b.start(Some(a.addr));
        }

        b.up();
        assert_same(&a, &b, &["LRANGE l 0 -1".into()]);
    }

    assert_eq!(a.stat("sync_full:"), 1);
    assert_eq!(a.stat("sync_partial_ok:"), 2);

    // More than is kept.
    client.run("CONFIG SET repl-backlog-size 1000");
    b.kill();
    client.run(&format!("RPUSH l {}", "x".repeat(2000)));
    b.start(Some(a.addr));
    b.up();
    assert_same(&a, &b, &["LRANGE l 0 -1".into()]);
    assert_eq!(a.stat("sync_full:"), 2);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_replica_of_another_primary_is_not_taken_for_ones_own() {
    let dir = temp("strangers");
    let [mut a, mut b] = pair(&dir);
    let mut c = Node::new(&dir, "c");
    c.options = Vec::new();
    a.start(None);
    b.start(None);
    c.start(Some(a.addr));
    c.up();
    a.client().run("SET of a");
    wait_until(|| c.client().run("GET of") == "a");
    b.client().run("SET of b");

    // Both of term 0, and their offsets are close.
    c.follow(&b);
    c.up();
    assert_same(&b, &c, &["GET of".into()]);

    // A replica that became a primary does not write on in the old one's name.
    c.kill();
    c.start(None);
    c.client().run("SET of c");
    c.follow(&b);
    c.up();
    assert_same(&b, &c, &["GET of".into()]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Keys that change together, so that a copy of a moment that never was shows.
const PAIRS: usize = 100;

fn fill(client: &mut Client) {
    let large = "x".repeat(20_000);

    for i in 0..2000 {
        client.run(&format!("SET large:{i} {large}"));
    }

    for i in 0..PAIRS {
        client.run(&format!("MSET x:{i} 0 y:{i} 0"));
        client.run(&format!("RPUSH l:{i} a b c d"));
    }
}

/// Changes pairs while `field` of `INFO` on `watched` says that a file is being
/// written, and for a while after. Returns the changes made during it.
fn change_during(client: &mut Client, watched: &Node, field: &str) -> usize {
    let mut admin = watched.client();
    let (mut during, mut after) = (0, 0);

    for i in 0.. {
        let (i, next) = (i % PAIRS, (i + 7) % PAIRS);
        client.run("MULTI");
        client.run(&format!("INCR x:{i}"));
        client.run(&format!("INCR y:{i}"));
        client.run(&format!("LMOVE l:{i} l:{next} LEFT RIGHT"));
        client.run("EXEC");
        // Both in one, so that neither key may be there without the other.
        client.run(&format!("RENAME x:{i} t:{i}"));
        client.run(&format!("RENAME t:{i} x:{i}"));

        if admin.run("INFO persistence").contains(field) {
            during += 1;
        } else {
            after += 1;
        }

        if after == PAIRS {
            break;
        }
    }

    during
}

fn pair_reads() -> Vec<String> {
    let all = (0..PAIRS).flat_map(|i| {
        [
            format!("MGET x:{i} y:{i} t:{i}"),
            format!("LRANGE l:{i} 0 -1"),
        ]
    });
    all.chain(["DBSIZE".into()]).collect()
}

#[test]
fn a_rewrite_takes_in_what_changes_meanwhile() {
    let dir = temp("rewriting");
    let [mut a, mut b] = pair(&dir);
    a.start(None);
    b.start(Some(a.addr));
    b.up();
    let mut client = a.client();
    fill(&mut client);

    // On the primary, then on the replica, which gets its changes another way.
    for node in [&a, &b] {
        let mut during = 0;

        // One may be over before much has changed, if this test has to wait for
        // its turn meanwhile.
        for _ in 0..10 {
            assert!(node.client().run("BGREWRITEAOF").starts_with("+Back"));
            during += change_during(&mut client, node, "aof_rewrite_in_progress:1");

            if during > 10 {
                break;
            }
        }

        assert!(during > 10, "{during}");
    }

    let reads = pair_reads();
    assert_same(&a, &b, &reads);
    a.signal("-STOP");
    b.kill();
    b.start(None);
    a.signal("-CONT");
    assert_same(&a, &b, &reads);

    // As the first is only now found to have been written right.
    a.kill();
    a.start(None);
    assert_same(&b, &a, &reads);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_backup_is_of_one_moment() {
    let dir = temp("one-moment");
    let backups = dir.join("backups");
    let [mut a, _] = pair(&dir);
    a.options = vec!["--backup-dir".into(), backups.to_str().unwrap().into()];
    a.start(None);
    let mut client = a.client();
    fill(&mut client);
    let mut during = 0;

    // As with a rewrite, one may be over too soon. Only the last is looked at.
    for _ in 0..10 {
        let _ = std::fs::remove_dir_all(&backups);
        std::fs::create_dir(&backups).unwrap();
        assert_eq!(client.run("BGSAVE"), "+Background saving started");
        during = change_during(&mut client, &a, "rdb_bgsave_in_progress:1");

        if during > 10 {
            break;
        }
    }

    assert!(during > 10, "{during}");

    let mut files = std::fs::read_dir(&backups).unwrap();
    let mut restored = Node::new(&dir, "restored");
    restored.options = Vec::new();
    std::fs::copy(files.next().unwrap().unwrap().path(), &restored.aof).unwrap();
    restored.start(None);
    let mut client = restored.client();
    let mut moved = 0;

    for i in 0..PAIRS {
        // The moment may be between the two renames.
        let names = [format!("GET x:{i}"), format!("GET t:{i}")];
        let mut held = names.map(|get| client.run(&get)).to_vec();
        held.retain(|value| value != "$-1");
        let [x] = &held[..] else {
            panic!("{i}: {held:?}");
        };
        assert_eq!(*x, client.run(&format!("GET y:{i}")));
        moved += x.parse::<usize>().unwrap();
    }

    let lengths = (0..PAIRS).map(|i| client.run(&format!("LLEN l:{i}")));
    let total: usize = lengths.map(|n| n[1..].parse::<usize>().unwrap()).sum();
    assert_eq!(total, 4 * PAIRS);
    assert!(moved > 0);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn clients_can_find_the_primary_after_a_switch() {
    let dir = temp("clients");
    let mut nodes = group(&dir);

    for node in &mut nodes {
        node.start(None);
    }

    let old = elected(&nodes);
    let mut reader = nodes[old].client();
    write(&nodes[old], "k", 1);
    assert_eq!(reader.run("GET k:0"), "0");
    assert!(reader.run("ROLE").starts_with("[master "));

    nodes[old].signal("-STOP");
    let others: Vec<usize> = (0..3).filter(|&i| i != old).collect();
    wait_until(|| {
        let leads = |&i: &usize| nodes[i].client().run("ROLE").starts_with("[master ");
        others.iter().any(leads)
    });
    let new = *others
        .iter()
        .find(|&&i| nodes[i].client().run("ROLE").starts_with("[master "))
        .unwrap();
    nodes[old].signal("-CONT");

    // One that only reads is let go, rather than left with a replica. Waiting
    // for that first: it lets go of every client, one asking how it is too.
    assert!(reader.closed());
    nodes[old].up();

    let addr = nodes[new].addr;
    let role = nodes[old].client().run("ROLE");
    let wanted = format!("[slave {} :{} connected ", addr.ip(), addr.port());
    assert!(role.starts_with(&wanted), "{role}");
    let refused = nodes[old].client().run("SET k v");
    assert!(refused.starts_with("-READONLY"), "{refused}");
    assert!(
        refused.ends_with(&format!("The primary is {addr}.")),
        "{refused}"
    );

    // The primary knows its replicas by where they listen.
    let role = nodes[new].client().run("ROLE");
    let port = nodes[old].addr.port();
    assert!(role.contains(&format!("[127.0.0.1 {port} ")), "{role}");
    std::fs::remove_dir_all(dir).unwrap();
}
